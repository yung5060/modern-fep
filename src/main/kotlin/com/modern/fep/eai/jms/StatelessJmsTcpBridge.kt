package com.modern.fep.eai.jms

import com.modern.fep.metrics.FepMetrics
import com.modern.fep.tcp.client.FepTcpClient
import com.modern.fep.tcp.protocol.CorrelationIdExtractor
import com.modern.fep.tcp.protocol.FixedOffsetCorrelationIdExtractor
import jakarta.annotation.PreDestroy
import jakarta.jms.Message
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory
import java.util.concurrent.Executors
import java.util.concurrent.Semaphore
import java.util.concurrent.ThreadFactory
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/**
 * GUID 인메모리 키 바인딩 없이 송신(Sender)과 수신(Receiver)을
 * 별도의 전용 스레드 풀로 완전 분리하여 처리하는 Stateless Pass-Through 브리지 (금융권 eLink 패턴 1).
 *
 * 동작 구조:
 * 1. **송신 전용 경로 (`fep-stateless-sender-*`)**:
 *    EAI 요청 큐에서 메시지를 받아 원시 바이트만 추출한 뒤,
 *    GUID 캐싱·응답 대기 없이 [FepTcpClient.sendFireAndForget]로 대외기관 소켓에 송신하고 즉시 종료한다.
 * 2. **수신 전용 경로 (`fep-stateless-receiver-*`)**:
 *    Netty EventLoop가 대외기관 응답을 받으면 비블로킹 버퍼 채널([inboundChannel])에 적재하고,
 *    별도의 수신 전용 스레드 풀 워커들이 꺼내어 EAI 고정 응답 큐(`defaultResponseQueue`)로 그대로 발행한다.
 * 3. **타임아웃/지연 추적**:
 *    FEP 메모리에 요청 상태를 보관하지 않으므로, 대외기관 응답 지연·타임아웃 추적은 앞단(계정계/EAI)이 담당한다.
 */
class StatelessJmsTcpBridge(
    private val tcpClient: FepTcpClient,
    private val responsePublisher: JmsResponsePublisher,
    private val defaultResponseQueue: String = FepEaiJmsProperties.DEFAULT_RESPONSE_QUEUE,
    private val correlationIdExtractor: CorrelationIdExtractor? = FixedOffsetCorrelationIdExtractor(),
    private val messageCodec: JmsMessageCodec = JmsMessageCodec(),
    private val senderThreads: Int = 2,
    private val receiverThreads: Int = 2,
    private val sendBufferCapacity: Int = 1024,
    private val receiveBufferCapacity: Int = 1024,
    private val propagateCorrelationIdHeader: Boolean = true,
    private val metrics: FepMetrics = FepMetrics.NOOP,
    private val onSendCompleted: ((payload: ByteArray, threadName: String) -> Unit)? = null,
    private val onSendFailed: ((payload: ByteArray, cause: Throwable) -> Unit)? = null,
    private val onReceiveDispatched: ((payload: ByteArray, threadName: String) -> Unit)? = null,
) : OutboundJmsMessageHandler, AutoCloseable {

    private val logger = LoggerFactory.getLogger(StatelessJmsTcpBridge::class.java)

    init {
        require(defaultResponseQueue.isNotBlank()) { "defaultResponseQueue must not be blank" }
        require(senderThreads > 0) { "senderThreads must be > 0, but was $senderThreads" }
        require(receiverThreads > 0) { "receiverThreads must be > 0, but was $receiverThreads" }
        require(sendBufferCapacity > 0) { "sendBufferCapacity must be > 0, but was $sendBufferCapacity" }
        require(receiveBufferCapacity > 0) { "receiveBufferCapacity must be > 0, but was $receiveBufferCapacity" }
    }

    private val senderDispatcher = Executors.newFixedThreadPool(
        senderThreads,
        namedDaemonThreadFactory("fep-stateless-sender"),
    ).asCoroutineDispatcher()

    private val receiverDispatcher = Executors.newFixedThreadPool(
        receiverThreads,
        namedDaemonThreadFactory("fep-stateless-receiver"),
    ).asCoroutineDispatcher()

    private val senderScope = CoroutineScope(
        SupervisorJob() + senderDispatcher + CoroutineName("fep-stateless-sender-scope"),
    )

    private val receiverScope = CoroutineScope(
        SupervisorJob() + receiverDispatcher + CoroutineName("fep-stateless-receiver-scope"),
    )

    private val sendBackpressureSemaphore = Semaphore(sendBufferCapacity)
    private val inboundChannel = Channel<ByteArray>(capacity = receiveBufferCapacity)
    private val closed = AtomicBoolean(false)

    private val _sentCount = AtomicLong(0)
    private val _sendFailureCount = AtomicLong(0)
    private val _receivedCount = AtomicLong(0)
    private val _droppedReceiveCount = AtomicLong(0)

    /** 대외기관 TCP 소켓으로 성공적으로 송신한 누적 전문 건수 */
    val sentCount: Long get() = _sentCount.get()

    /** TCP 송신 단계에서 실패한 누적 건수 */
    val sendFailureCount: Long get() = _sendFailureCount.get()

    /** 대외기관으로부터 수신하여 EAI 응답 큐로 발행한 누적 전문 건수 */
    val receivedCount: Long get() = _receivedCount.get()

    /** 수신 버퍼 초과로 유실된 누적 건수 */
    val droppedReceiveCount: Long get() = _droppedReceiveCount.get()

    init {
        startReceiverWorkers()
        tcpClient.setInboundMessageListener { payload ->
            enqueueInboundPayload(payload)
        }
        logger.info(
            "StatelessJmsTcpBridge initialized (senderThreads={}, receiverThreads={}, responseQueue={}, propagateCorrelationIdHeader={}).",
            senderThreads,
            receiverThreads,
            defaultResponseQueue,
            propagateCorrelationIdHeader,
        )
    }

    /**
     * 송신 전용 진입점: JMS 리스너 스레드에서 원시 바이트만 추출하고
     * 송신 전용 스레드 풀(`fep-stateless-sender-*`)로 비동기 위임한다.
     */
    override fun onJmsMessage(message: Message) {
        if (closed.get()) {
            logger.warn("Ignoring incoming JMS message because StatelessJmsTcpBridge is closed.")
            return
        }

        val payload = try {
            messageCodec.extractPayload(message)
        } catch (ex: Throwable) {
            _sendFailureCount.incrementAndGet()
            logger.error("Failed to extract payload from JMS message in stateless mode.", ex)
            return
        }

        try {
            sendBackpressureSemaphore.acquire()
        } catch (ex: InterruptedException) {
            Thread.currentThread().interrupt()
            logger.warn("Interrupted while waiting for stateless send permit.")
            return
        }

        var launched = false
        try {
            if (closed.get()) return
            senderScope.launch {
                try {
                    val senderThread = Thread.currentThread().name
                    tcpClient.sendFireAndForget(payload)
                    _sentCount.incrementAndGet()
                    metrics.recordEaiOutboundMessage(FepMetrics.MODE_STATELESS, "send", FepMetrics.OUTCOME_SUCCESS)
                    onSendCompleted?.invoke(payload, senderThread)
                } catch (ex: CancellationException) {
                    throw ex
                } catch (ex: Throwable) {
                    _sendFailureCount.incrementAndGet()
                    metrics.recordEaiOutboundMessage(FepMetrics.MODE_STATELESS, "send", FepMetrics.OUTCOME_ERROR)
                    logger.warn(
                        "Stateless TCP sendFireAndForget failed ({} bytes): {}",
                        payload.size,
                        ex.message,
                    )
                    onSendFailed?.invoke(payload, ex)
                } finally {
                    sendBackpressureSemaphore.release()
                }
            }
            launched = true
        } finally {
            if (!launched) {
                sendBackpressureSemaphore.release()
            }
        }
    }

    private fun startReceiverWorkers() {
        repeat(receiverThreads) { idx ->
            receiverScope.launch(CoroutineName("fep-stateless-receiver-worker-$idx")) {
                for (payload in inboundChannel) {
                    handleInboundPayload(payload)
                }
            }
        }
    }

    /**
     * Netty EventLoop 스레드에서 호출되므로 블로킹 없이 수신 채널에 적재만 수행한다.
     */
    private fun enqueueInboundPayload(payload: ByteArray) {
        if (closed.get()) return
        val result = inboundChannel.trySend(payload)
        if (result.isFailure) {
            _droppedReceiveCount.incrementAndGet()
            metrics.recordEaiOutboundMessage(FepMetrics.MODE_STATELESS, "receive", FepMetrics.OUTCOME_DROPPED)
            logger.error(
                "Inbound stateless receive buffer (capacity={}) is full or closed; dropping {} byte frame.",
                receiveBufferCapacity,
                payload.size,
            )
        }
    }

    /**
     * 수신 전용 스레드 풀(`fep-stateless-receiver-*`)에서 실행되며,
     * GUID 인메모리 바인딩 조회 없이 응답 큐로 그대로 발행한다.
     */
    private suspend fun handleInboundPayload(payload: ByteArray) {
        val receiverThread = Thread.currentThread().name
        val extractor = correlationIdExtractor
        val headerCorrelationId = if (propagateCorrelationIdHeader && extractor != null) {
            runCatching { extractor.extract(payload) }.getOrNull()
        } else {
            null
        }

        try {
            responsePublisher.publishSuccess(
                replyTo = null,
                defaultResponseQueue = defaultResponseQueue,
                correlationId = headerCorrelationId,
                payload = payload,
            )
            _receivedCount.incrementAndGet()
            metrics.recordEaiOutboundMessage(FepMetrics.MODE_STATELESS, "receive", FepMetrics.OUTCOME_SUCCESS)
            onReceiveDispatched?.invoke(payload, receiverThread)
        } catch (ex: CancellationException) {
            throw ex
        } catch (ex: Throwable) {
            metrics.recordEaiOutboundMessage(FepMetrics.MODE_STATELESS, "receive", FepMetrics.OUTCOME_ERROR)
            logger.error(
                "Failed to publish inbound stateless response to {} ({} bytes, correlationId={}).",
                defaultResponseQueue,
                payload.size,
                headerCorrelationId,
                ex,
            )
        }
    }

    @PreDestroy
    override fun close() {
        if (closed.compareAndSet(false, true)) {
            logger.info("Shutting down StatelessJmsTcpBridge...")
            tcpClient.setInboundMessageListener(null)
            inboundChannel.close()
            senderScope.cancel()
            receiverScope.cancel()
            senderDispatcher.close()
            receiverDispatcher.close()
        }
    }

    private companion object {
        fun namedDaemonThreadFactory(prefix: String): ThreadFactory {
            val sequence = AtomicInteger(1)
            return ThreadFactory { runnable ->
                Thread(runnable, "$prefix-${sequence.getAndIncrement()}").apply {
                    isDaemon = true
                }
            }
        }
    }
}
