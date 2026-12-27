package com.modern.fep.eai.jms

import com.modern.fep.metrics.FepMetrics
import com.modern.fep.tcp.client.FepTcpClient
import com.modern.fep.tcp.exception.FepConnectionClosedException
import com.modern.fep.tcp.exception.FepDuplicateCorrelationIdException
import com.modern.fep.tcp.exception.FepFrameException
import com.modern.fep.tcp.exception.FepNotConnectedException
import com.modern.fep.tcp.exception.FepRequestTimeoutException
import com.modern.fep.tcp.protocol.CorrelationIdExtractor
import com.modern.fep.tcp.protocol.FixedOffsetCorrelationIdExtractor
import jakarta.annotation.PreDestroy
import jakarta.jms.Destination
import jakarta.jms.Message
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory
import java.util.concurrent.Semaphore
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.time.Duration

/**
 * EAI(JMS 요청 큐) → FEP([FepTcpClient]) → 대외기관(TCP) → EAI(JMS 응답 큐) 당발(Outbound) 비동기 브리지.
 *
 * 동작 원칙:
 * 1. JMS 리스너 스레드에서는 JMS [Message]의 바이트 페이로드와 헤더(`JMSCorrelationID`, `JMSReplyTo`)만
 *    즉시 추출하고, [Semaphore]로 최대 동시 처리 건수(백프레셔)를 제어한 뒤 코루틴으로 비동기 위임한다.
 * 2. 코루틴 내부에서 Non-Blocking [FepTcpClient.send]로 대외기관 응답을 대기하므로,
 *    적은 JMS 리스너 스레드(예: 2~4개)로도 수백 건의 동시 멀티플렉싱 거래를 처리할 수 있다.
 * 3. 응답 시 `JMSReplyTo`가 있으면 우선 사용하고, 없으면 고정 응답 큐로 `JMSCorrelationID`를 유지해 회신한다.
 * 4. TCP 타임아웃·단절·미연결 등 오류 발생 시 EAI가 무한 대기하지 않도록 오류 응답 메시지를 즉시 회신한다.
 */
class OutboundJmsToTcpBridge(
    private val tcpClient: FepTcpClient,
    private val responsePublisher: JmsResponsePublisher,
    private val defaultResponseQueue: String = FepEaiJmsProperties.DEFAULT_RESPONSE_QUEUE,
    private val correlationIdExtractor: CorrelationIdExtractor = FixedOffsetCorrelationIdExtractor(),
    private val messageCodec: JmsMessageCodec = JmsMessageCodec(),
    private val maxInFlightRequests: Int = 256,
    private val requestTimeout: Duration? = null,
    private val metrics: FepMetrics = FepMetrics.NOOP,
) : OutboundJmsMessageHandler, AutoCloseable {

    private val logger = LoggerFactory.getLogger(OutboundJmsToTcpBridge::class.java)

    private val bridgeScope = CoroutineScope(
        SupervisorJob() + Dispatchers.Default + CoroutineName("fep-eai-jms-outbound-bridge"),
    )
    private val inFlightSemaphore = Semaphore(maxInFlightRequests)
    private val closed = AtomicBoolean(false)

    init {
        require(defaultResponseQueue.isNotBlank()) { "defaultResponseQueue must not be blank" }
        require(maxInFlightRequests > 0) { "maxInFlightRequests must be > 0, but was $maxInFlightRequests" }
        metrics.bindEaiOutboundInFlightGauge(FepMetrics.MODE_STATEFUL) { inFlightCount }
    }

    /**
     * 현재 코루틴에 위임되어 처리 중인 EAI ↔ TCP 인플라이트 거래 수.
     */
    val inFlightCount: Int
        get() = maxInFlightRequests - inFlightSemaphore.availablePermits()

    /**
     * Spring JMS 리스너 진입점.
     * 리스너 스레드에서 즉시 페이로드/헤더를 추출하고 코루틴으로 비동기 위임한 뒤 반환한다.
     */
    override fun onJmsMessage(message: Message) {
        if (closed.get()) {
            logger.warn("Ignoring incoming JMS message because OutboundJmsToTcpBridge is closed.")
            return
        }

        val replyTo = runCatching { message.jmsReplyTo }.getOrNull()
        val headerCorrelationId = runCatching { message.jmsCorrelationID?.takeIf { it.isNotBlank() } }.getOrNull()

        val payload = try {
            messageCodec.extractPayload(message)
        } catch (ex: Throwable) {
            logger.error("Failed to extract payload from JMS message (jmsCorrelationId={}).", headerCorrelationId, ex)
            if (headerCorrelationId != null) {
                dispatchWithBackpressure {
                    safePublishError(
                        replyTo = replyTo,
                        correlationId = headerCorrelationId,
                        errorCode = JmsMessageCodec.ERROR_FRAME,
                        errorMessage = ex.message ?: "Failed to extract JMS payload",
                    )
                }
            }
            return
        }

        dispatchWithBackpressure {
            processOutboundRequest(
                payload = payload,
                headerCorrelationId = headerCorrelationId,
                replyTo = replyTo,
            )
        }
    }

    private fun dispatchWithBackpressure(block: suspend () -> Unit) {
        try {
            inFlightSemaphore.acquire()
        } catch (ex: InterruptedException) {
            Thread.currentThread().interrupt()
            logger.warn("Interrupted while waiting for in-flight concurrency permit.")
            return
        }

        var launched = false
        try {
            if (closed.get()) {
                return
            }
            bridgeScope.launch {
                try {
                    block()
                } finally {
                    inFlightSemaphore.release()
                }
            }
            launched = true
        } finally {
            if (!launched) {
                inFlightSemaphore.release()
            }
        }
    }

    private suspend fun processOutboundRequest(
        payload: ByteArray,
        headerCorrelationId: String?,
        replyTo: Destination?,
    ) {
        val startedAt = System.nanoTime()
        val tcpCorrelationId = try {
            correlationIdExtractor.extract(payload)
        } catch (ex: FepFrameException) {
            metrics.recordEaiOutboundMessage(
                mode = FepMetrics.MODE_STATEFUL,
                direction = "roundtrip",
                outcome = FepMetrics.OUTCOME_FRAME_ERROR,
                durationNanos = System.nanoTime() - startedAt,
            )
            logger.warn(
                "Failed to extract TCP correlationId from payload (jmsCorrelationId={}): {}",
                headerCorrelationId,
                ex.message,
            )
            if (headerCorrelationId != null) {
                safePublishError(
                    replyTo = replyTo,
                    correlationId = headerCorrelationId,
                    errorCode = JmsMessageCodec.ERROR_FRAME,
                    errorMessage = ex.message ?: "Invalid telegram correlation ID",
                )
            }
            return
        }

        val replyCorrelationId = headerCorrelationId ?: tcpCorrelationId

        try {
            val tcpResponse = tcpClient.send(
                correlationId = tcpCorrelationId,
                payload = payload,
                timeout = requestTimeout,
            )
            responsePublisher.publishSuccess(
                replyTo = replyTo,
                defaultResponseQueue = defaultResponseQueue,
                correlationId = replyCorrelationId,
                payload = tcpResponse,
            )
            metrics.recordEaiOutboundMessage(
                mode = FepMetrics.MODE_STATEFUL,
                direction = "roundtrip",
                outcome = FepMetrics.OUTCOME_SUCCESS,
                durationNanos = System.nanoTime() - startedAt,
            )
        } catch (ex: CancellationException) {
            throw ex
        } catch (ex: Throwable) {
            val errorCode = mapErrorCode(ex)
            metrics.recordEaiOutboundMessage(
                mode = FepMetrics.MODE_STATEFUL,
                direction = "roundtrip",
                outcome = errorCode.lowercase(),
                durationNanos = System.nanoTime() - startedAt,
            )
            logger.warn(
                "Outbound FEP transaction failed (tcpCorrelationId={}, jmsCorrelationId={}, errorCode={}): {}",
                tcpCorrelationId,
                replyCorrelationId,
                errorCode,
                ex.message,
            )
            safePublishError(
                replyTo = replyTo,
                correlationId = replyCorrelationId,
                errorCode = errorCode,
                errorMessage = ex.message ?: errorCode,
            )
        }
    }

    private suspend fun safePublishError(
        replyTo: Destination?,
        correlationId: String,
        errorCode: String,
        errorMessage: String,
    ) {
        try {
            responsePublisher.publishError(
                replyTo = replyTo,
                defaultResponseQueue = defaultResponseQueue,
                correlationId = correlationId,
                errorCode = errorCode,
                errorMessage = errorMessage,
            )
        } catch (ex: CancellationException) {
            throw ex
        } catch (ex: Throwable) {
            logger.error(
                "Failed to publish JMS error reply (correlationId={}, errorCode={}).",
                correlationId,
                errorCode,
                ex,
            )
        }
    }

    private fun mapErrorCode(ex: Throwable): String = when (ex) {
        is FepRequestTimeoutException -> JmsMessageCodec.ERROR_TIMEOUT
        is FepNotConnectedException -> JmsMessageCodec.ERROR_NOT_CONNECTED
        is FepConnectionClosedException -> JmsMessageCodec.ERROR_CONNECTION_CLOSED
        is FepDuplicateCorrelationIdException -> JmsMessageCodec.ERROR_DUPLICATE_CORRELATION_ID
        is FepFrameException -> JmsMessageCodec.ERROR_FRAME
        else -> JmsMessageCodec.ERROR_INTERNAL
    }

    @PreDestroy
    override fun close() {
        if (closed.compareAndSet(false, true)) {
            logger.info("Shutting down OutboundJmsToTcpBridge...")
            bridgeScope.cancel()
        }
    }
}
