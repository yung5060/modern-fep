package com.modern.fep.mock.core

import com.modern.fep.mock.codec.FixedLengthEucKrTelegram
import com.modern.fep.mock.codec.MockAsciiLengthFrameDecoder
import com.modern.fep.mock.config.MockInstitutionProperties
import jakarta.annotation.PreDestroy
import jakarta.jms.BytesMessage
import jakarta.jms.ConnectionFactory
import jakarta.jms.Message
import jakarta.jms.Session
import jakarta.jms.TextMessage
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.jms.annotation.EnableJms
import org.springframework.jms.annotation.JmsListener
import org.springframework.jms.config.DefaultJmsListenerContainerFactory
import org.springframework.jms.core.JmsTemplate
import org.springframework.jms.core.SessionCallback
import java.nio.charset.StandardCharsets
import java.security.SecureRandom
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

data class MockCoreStatus(
    val enabled: Boolean,
    val requestQueue: String,
    val responseQueue: String,
    val outboundRequestQueue: String,
    val outboundResponseQueue: String,
    val defaultDelayMs: Long,
    val receivedRequests: Long,
    val sentResponses: Long,
    val droppedRequests: Long,
    val outboundSentRequests: Long,
    val outboundReceivedResponses: Long,
)

data class CoreOutboundSendResult(
    val txId: String,
    val request: String,
    val response: String,
    val fepStatus: String?,
    val fepErrorCode: String?,
    val fepErrorMessage: String?,
    val elapsedMs: Long,
)

data class CoreOutboundFixedSendResult(
    val txId: String,
    val requestBytes: Int,
    val responseBytes: Int,
    val decoded: FixedLengthEucKrTelegram.DecodedFixedTelegram?,
    val fepStatus: String?,
    val fepErrorCode: String?,
    val fepErrorMessage: String?,
    val elapsedMs: Long,
)

class CoreOutboundTimeoutException(message: String) : RuntimeException(message)

/**
 * 타발(Inbound) E2E 테스트용 Mock 내부 승인계/계정계 JMS 자동 응답기.
 *
 * `FEP.INBOUND.REQ.Q`로부터 타발 요청 전문을 수신한 뒤 `FEP_SOURCE_CHANNEL_ID`와 `JMSCorrelationID`를
 * 그대로 유지해 `FEP.INBOUND.RES.Q`로 승인/거절 응답을 자동 회신한다.
 *
 * 본문(거래고유번호 12바이트 이후) 시뮬레이션 규칙:
 * - `DROP...` : 의도적 무응답 (타임아웃 테스트)
 * - `DELAY:<ms>:<내용>` : 지정된 ms 비동기 지연 후 `<txId>APPROVED:<내용>` 응답
 * - `DECLINE...` : `<txId>DECLINED:<본문>` 거절 응답
 * - 일반 전문 : `defaultDelayMs` 후 `<txId>APPROVED:<본문>` 승인 응답
 */
class MockCoreApprovalSimulator(
    private val connectionFactory: ConnectionFactory,
    private val jmsTemplate: JmsTemplate,
    private val properties: MockInstitutionProperties.CoreSimulatorProperties,
) : AutoCloseable {

    private val logger = LoggerFactory.getLogger(MockCoreApprovalSimulator::class.java)

    private val simulatorScope = CoroutineScope(
        SupervisorJob() + Dispatchers.IO + CoroutineName("mock-core-approval-simulator"),
    )

    private val defaultDelayMs = AtomicLong(properties.defaultDelayMs)
    private val bootInstanceTag = generateBootTag()
    private val outboundSequence = AtomicLong(1)
    private val receivedRequests = AtomicLong(0)
    private val sentResponses = AtomicLong(0)
    private val droppedRequests = AtomicLong(0)
    private val outboundSentRequests = AtomicLong(0)
    private val outboundReceivedResponses = AtomicLong(0)

    @JmsListener(
        destination = "\${mock.institution.core-simulator.request-queue:FEP.INBOUND.REQ.Q}",
        containerFactory = MockCoreSimulatorConfiguration.LISTENER_FACTORY_BEAN_NAME,
    )
    fun onInboundRequest(message: Message) {
        val sourceChannelId = runCatching {
            message.getStringProperty(HEADER_FEP_SOURCE_CHANNEL_ID)?.takeIf { it.isNotBlank() }
        }.getOrNull()
        val correlationId = runCatching {
            message.jmsCorrelationID?.takeIf { it.isNotBlank() }
        }.getOrNull()
        val payload = extractPayload(message)

        receivedRequests.incrementAndGet()

        // PoC EUC-KR 고정길이 전문([20..24) == "REQ ")이면 원문 바이트를 보존한 채 응답코드만 갱신한다.
        if (FixedLengthEucKrTelegram.isFixedLengthRequest(payload)) {
            val txId = FixedLengthEucKrTelegram.extractGuid(payload)
            val memo = FixedLengthEucKrTelegram.extractMemo(payload)
            logger.debug(
                "MockCoreApprovalSimulator received fixed EUC-KR request (txId='{}', channelId='{}', bytes={}).",
                txId,
                sourceChannelId,
                payload.size,
            )
            if (memo.startsWith("DROP")) {
                droppedRequests.incrementAndGet()
                logger.info("MockCoreApprovalSimulator simulating DROP for fixed txId='{}'.", txId)
                return
            }

            val (replyDelayMs, responseBytes) = when {
                memo.startsWith("DELAY:") -> {
                    val parts = memo.split(":", limit = 3)
                    val parsedDelay = parts.getOrNull(1)?.toLongOrNull()?.coerceAtLeast(0L) ?: defaultDelayMs.get()
                    val innerMemo = parts.getOrNull(2) ?: ""
                    parsedDelay to FixedLengthEucKrTelegram.buildResponse(
                        requestPayload = payload,
                        responseCode = FixedLengthEucKrTelegram.CODE_SUCCESS,
                        memoOverride = innerMemo,
                    )
                }

                memo.startsWith("DECLINE") -> {
                    defaultDelayMs.get() to FixedLengthEucKrTelegram.buildResponse(
                        requestPayload = payload,
                        responseCode = FixedLengthEucKrTelegram.CODE_DECLINED,
                    )
                }

                else -> {
                    defaultDelayMs.get() to FixedLengthEucKrTelegram.buildResponse(
                        requestPayload = payload,
                        responseCode = FixedLengthEucKrTelegram.CODE_SUCCESS,
                    )
                }
            }

            launchReply(replyDelayMs, correlationId, sourceChannelId, txId, responseBytes)
            return
        }

        val text = String(payload, StandardCharsets.UTF_8)
        val hasLenPrefix = payload.size >= FixedLengthEucKrTelegram.GUID_OFFSET + FixedLengthEucKrTelegram.GUID_LENGTH &&
            MockAsciiLengthFrameDecoder.hasEmbeddedLengthHeader(
                payload,
                FixedLengthEucKrTelegram.TOTAL_LENGTH_FIELD_LENGTH,
                lengthIncludesHeader = true,
            )
        val guidStart = if (hasLenPrefix) FixedLengthEucKrTelegram.GUID_OFFSET else 0
        val guidEnd = guidStart + FixedLengthEucKrTelegram.GUID_LENGTH
        val txId = if (text.length >= guidEnd) text.substring(guidStart, guidEnd) else ""
        val body = if (text.length >= guidEnd) text.substring(guidEnd) else text

        logger.debug(
            "MockCoreApprovalSimulator received inbound request (txId='{}', channelId='{}'): '{}'",
            txId,
            sourceChannelId,
            text,
        )

        if (body.startsWith("DROP")) {
            droppedRequests.incrementAndGet()
            logger.info("MockCoreApprovalSimulator simulating DROP for txId='{}'.", txId)
            return
        }

        val (replyDelayMs, responseText) = when {
            body.startsWith("DELAY:") -> {
                val parts = body.split(":", limit = 3)
                val parsedDelay = parts.getOrNull(1)?.toLongOrNull()?.coerceAtLeast(0L) ?: defaultDelayMs.get()
                val innerBody = parts.getOrNull(2) ?: ""
                parsedDelay to "${txId}APPROVED:$innerBody"
            }

            body.startsWith("DECLINE") -> {
                defaultDelayMs.get() to "${txId}DECLINED:$body"
            }

            else -> {
                defaultDelayMs.get() to "${txId}APPROVED:$body"
            }
        }

        val rawResponseBytes = responseText.toByteArray(StandardCharsets.UTF_8)
        val responseBytes = if (hasLenPrefix) FixedLengthEucKrTelegram.wrapWithTotalLength(rawResponseBytes) else rawResponseBytes
        launchReply(replyDelayMs, correlationId, sourceChannelId, txId, responseBytes)
    }

    private fun launchReply(
        replyDelayMs: Long,
        correlationId: String?,
        sourceChannelId: String?,
        txId: String,
        responseBytes: ByteArray,
    ) {
        simulatorScope.launch {
            try {
                if (replyDelayMs > 0L) {
                    delay(replyDelayMs)
                }
                jmsTemplate.send(properties.responseQueue) { session ->
                    session.createBytesMessage().apply {
                        if (!correlationId.isNullOrBlank()) {
                            jmsCorrelationID = correlationId
                        }
                        if (!sourceChannelId.isNullOrBlank()) {
                            setStringProperty(HEADER_FEP_SOURCE_CHANNEL_ID, sourceChannelId)
                        }
                        writeBytes(responseBytes)
                    }
                }
                sentResponses.incrementAndGet()
                logger.debug(
                    "MockCoreApprovalSimulator replied to {} (txId='{}', channelId='{}', bytes={}).",
                    properties.responseQueue,
                    txId,
                    sourceChannelId,
                    responseBytes.size,
                )
            } catch (ex: CancellationException) {
                throw ex
            } catch (ex: Throwable) {
                logger.error("MockCoreApprovalSimulator failed to publish reply for txId='{}'.", txId, ex)
            }
        }
    }

    /**
     * 내부 승인계/계정계 입장에서 `FEP.OUTBOUND.REQ.Q`로 당발 요청을 발행하고
     * `FEP.OUTBOUND.RES.Q`에서 `JMSCorrelationID`로 매칭되는 응답을 대기해 반환한다.
     */
    suspend fun sendOutboundRequest(
        txId: String?,
        body: String,
        timeoutMs: Long? = null,
    ): CoreOutboundSendResult = withContext(Dispatchers.IO) {
        val resolvedTxId = resolveOutboundTxId(txId)
        val requestText = resolvedTxId + body
        val requestBytes = FixedLengthEucKrTelegram.wrapWithTotalLength(requestText.toByteArray(StandardCharsets.UTF_8))
        val effectiveTimeoutMs = (timeoutMs ?: properties.outboundDefaultTimeoutMs).coerceAtLeast(100L)

        val startedAt = System.nanoTime()
        jmsTemplate.send(properties.outboundRequestQueue) { session ->
            session.createBytesMessage().apply {
                jmsCorrelationID = resolvedTxId
                writeBytes(requestBytes)
            }
        }
        outboundSentRequests.incrementAndGet()
        logger.debug(
            "MockCoreApprovalSimulator published outbound request to {} (txId='{}'): '{}'",
            properties.outboundRequestQueue,
            resolvedTxId,
            requestText,
        )

        val received = receiveReplyInOpenSession(
            queueName = properties.outboundResponseQueue,
            selector = "JMSCorrelationID = '$resolvedTxId'",
            timeoutMs = effectiveTimeoutMs,
        ) ?: throw CoreOutboundTimeoutException(
            "Outbound JMS request timed out after ${effectiveTimeoutMs}ms waiting on ${properties.outboundResponseQueue} (txId=$resolvedTxId)",
        )

        outboundReceivedResponses.incrementAndGet()
        val elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt)
        val rawReplyBytes = received.payload
        val responseText = if (MockAsciiLengthFrameDecoder.hasEmbeddedLengthHeader(
                rawReplyBytes,
                FixedLengthEucKrTelegram.TOTAL_LENGTH_FIELD_LENGTH,
                lengthIncludesHeader = true,
            )
        ) {
            String(
                rawReplyBytes,
                FixedLengthEucKrTelegram.TOTAL_LENGTH_FIELD_LENGTH,
                rawReplyBytes.size - FixedLengthEucKrTelegram.TOTAL_LENGTH_FIELD_LENGTH,
                StandardCharsets.UTF_8,
            )
        } else {
            String(rawReplyBytes, StandardCharsets.UTF_8)
        }

        CoreOutboundSendResult(
            txId = resolvedTxId,
            request = requestText,
            response = responseText,
            fepStatus = received.fepStatus,
            fepErrorCode = received.fepErrorCode,
            fepErrorMessage = received.fepErrorMessage,
            elapsedMs = elapsedMs,
        )
    }

    /**
     * PoC EUC-KR 고정길이 전문(`ByteArray`)을 `FEP.OUTBOUND.REQ.Q`로 발행하고
     * `FEP.OUTBOUND.RES.Q` 응답을 바이트 원형 그대로 수신·판독한다.
     */
    suspend fun sendOutboundFixedRequest(
        txId: String?,
        interfaceId: String,
        customerName: String,
        amount: Long,
        memo: String = "",
        timeoutMs: Long? = null,
    ): CoreOutboundFixedSendResult = withContext(Dispatchers.IO) {
        val resolvedTxId = resolveOutboundTxId(txId)
        val requestBytes = FixedLengthEucKrTelegram.encode(
            guid = resolvedTxId,
            interfaceId = interfaceId,
            responseCode = FixedLengthEucKrTelegram.CODE_REQUEST,
            customerName = customerName,
            amount = amount,
            memo = memo,
        )
        val effectiveTimeoutMs = (timeoutMs ?: properties.outboundDefaultTimeoutMs).coerceAtLeast(100L)

        val startedAt = System.nanoTime()
        jmsTemplate.send(properties.outboundRequestQueue) { session ->
            session.createBytesMessage().apply {
                jmsCorrelationID = resolvedTxId
                writeBytes(requestBytes)
            }
        }
        outboundSentRequests.incrementAndGet()

        val received = receiveReplyInOpenSession(
            queueName = properties.outboundResponseQueue,
            selector = "JMSCorrelationID = '$resolvedTxId'",
            timeoutMs = effectiveTimeoutMs,
        ) ?: throw CoreOutboundTimeoutException(
            "Outbound fixed JMS request timed out after ${effectiveTimeoutMs}ms waiting on ${properties.outboundResponseQueue} (txId=$resolvedTxId)",
        )

        outboundReceivedResponses.incrementAndGet()
        val elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt)
        val responseBytes = received.payload

        CoreOutboundFixedSendResult(
            txId = resolvedTxId,
            requestBytes = requestBytes.size,
            responseBytes = responseBytes.size,
            decoded = FixedLengthEucKrTelegram.decodeOrNull(responseBytes),
            fepStatus = received.fepStatus,
            fepErrorCode = received.fepErrorCode,
            fepErrorMessage = received.fepErrorMessage,
            elapsedMs = elapsedMs,
        )
    }

    private data class ReceivedOutboundReply(
        val payload: ByteArray,
        val fepStatus: String?,
        val fepErrorCode: String?,
        val fepErrorMessage: String?,
    )

    /**
     * Artemis LargeMessage(>100KB)는 세션이 열려 있는 동안 `readBytes()`를 완료해야
     * `AMQ219023 (lost connection with its session)` 예외가 나지 않으므로 `SessionCallback` 내부에서 추출한다.
     */
    private fun receiveReplyInOpenSession(
        queueName: String,
        selector: String,
        timeoutMs: Long,
    ): ReceivedOutboundReply? {
        val receiverTemplate = JmsTemplate(connectionFactory)
        return receiverTemplate.execute(
            SessionCallback { session ->
                val queue = session.createQueue(queueName)
                session.createConsumer(queue, selector).use { consumer ->
                    val reply = consumer.receive(timeoutMs) ?: return@SessionCallback null
                    ReceivedOutboundReply(
                        payload = extractPayload(reply),
                        fepStatus = runCatching { reply.getStringProperty("FEP_STATUS") }.getOrNull(),
                        fepErrorCode = runCatching { reply.getStringProperty("FEP_ERROR_CODE") }.getOrNull(),
                        fepErrorMessage = runCatching { reply.getStringProperty("FEP_ERROR_MESSAGE") }.getOrNull(),
                    )
                }
            },
            true,
        )
    }

    private fun resolveOutboundTxId(rawTxId: String?): String {
        val trimmed = rawTxId?.trim().orEmpty()
        if (trimmed.isEmpty()) {
            return FixedLengthEucKrTelegram.generateGuid("OB", bootInstanceTag, outboundSequence.getAndIncrement())
        }
        return if (trimmed.length >= FixedLengthEucKrTelegram.GUID_LENGTH) {
            trimmed.substring(0, FixedLengthEucKrTelegram.GUID_LENGTH)
        } else {
            trimmed.padEnd(FixedLengthEucKrTelegram.GUID_LENGTH, '0')
        }
    }

    fun updateDelay(newDelayMs: Long): MockCoreStatus {
        require(newDelayMs >= 0L) { "defaultDelayMs must be >= 0" }
        defaultDelayMs.set(newDelayMs)
        logger.info("Updated MockCoreApprovalSimulator defaultDelayMs={}", newDelayMs)
        return snapshot()
    }

    fun snapshot(): MockCoreStatus = MockCoreStatus(
        enabled = properties.enabled,
        requestQueue = properties.requestQueue,
        responseQueue = properties.responseQueue,
        outboundRequestQueue = properties.outboundRequestQueue,
        outboundResponseQueue = properties.outboundResponseQueue,
        defaultDelayMs = defaultDelayMs.get(),
        receivedRequests = receivedRequests.get(),
        sentResponses = sentResponses.get(),
        droppedRequests = droppedRequests.get(),
        outboundSentRequests = outboundSentRequests.get(),
        outboundReceivedResponses = outboundReceivedResponses.get(),
    )

    private fun extractPayload(message: Message): ByteArray = when (message) {
        is BytesMessage -> {
            val len = message.bodyLength.toInt()
            if (len <= 0) ByteArray(0) else ByteArray(len).also { message.readBytes(it) }
        }

        is TextMessage -> (message.text ?: "").toByteArray(StandardCharsets.UTF_8)
        else -> ByteArray(0)
    }

    @PreDestroy
    override fun close() {
        simulatorScope.cancel()
    }

    companion object {
        const val HEADER_FEP_SOURCE_CHANNEL_ID = "FEP_SOURCE_CHANNEL_ID"
        private const val BASE36_CHARS = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
        private val RANDOM = SecureRandom()

        private fun generateBootTag(): String =
            buildString(4) {
                repeat(4) { append(BASE36_CHARS[RANDOM.nextInt(BASE36_CHARS.length)]) }
            }
    }
}

@Configuration
@EnableJms
@ConditionalOnProperty(
    prefix = "mock.institution.core-simulator",
    name = ["enabled"],
    havingValue = "true",
)
class MockCoreSimulatorConfiguration {

    @Bean(name = [LISTENER_FACTORY_BEAN_NAME])
    fun mockCoreJmsListenerContainerFactory(
        connectionFactory: ConnectionFactory,
        properties: MockInstitutionProperties,
    ): DefaultJmsListenerContainerFactory = DefaultJmsListenerContainerFactory().apply {
        setConnectionFactory(connectionFactory)
        setConcurrency(properties.coreSimulator.listenerConcurrency)
        setSessionAcknowledgeMode(Session.AUTO_ACKNOWLEDGE)
    }

    @Bean
    fun mockCoreApprovalSimulator(
        connectionFactory: ConnectionFactory,
        properties: MockInstitutionProperties,
    ): MockCoreApprovalSimulator {
        val coreJmsTemplate = JmsTemplate(connectionFactory).apply {
            val ttlMs = properties.coreSimulator.messageTtl.toMillis()
            if (ttlMs > 0L) {
                isExplicitQosEnabled = true
                timeToLive = ttlMs
            }
        }
        return MockCoreApprovalSimulator(
            connectionFactory = connectionFactory,
            jmsTemplate = coreJmsTemplate,
            properties = properties.coreSimulator,
        )
    }

    companion object {
        const val LISTENER_FACTORY_BEAN_NAME = "mockCoreJmsListenerContainerFactory"
    }
}
