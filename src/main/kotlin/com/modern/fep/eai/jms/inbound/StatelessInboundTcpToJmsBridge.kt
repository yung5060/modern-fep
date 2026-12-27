package com.modern.fep.eai.jms.inbound

import com.modern.fep.eai.jms.JmsMessageCodec
import com.modern.fep.metrics.FepMetrics
import com.modern.fep.tcp.protocol.CorrelationIdExtractor
import com.modern.fep.tcp.protocol.FixedOffsetCorrelationIdExtractor
import com.modern.fep.tcp.server.FepTcpServer
import com.modern.fep.tcp.server.InboundTcpFrame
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
 * 타발(Inbound) 거래용 GUID 인메모리 바인딩 없는 송·수신 완전 분리 브리지 (`mode=STATELESS`, eLink 패턴 1).
 *
 * 동작 구조:
 * 1. **타발 수신 전용 경로 (`fep-inbound-receiver-*`)**:
 *    대외기관/VAN TCP 소켓에서 전문이 들어오면 Netty EventLoop가 논블로킹 버퍼 채널([inboundTcpChannel])에 적재하고,
 *    수신 전용 스레드 풀이 꺼내어 `FEP.INBOUND.REQ.Q`로 즉시 발행한다.
 *    이때 원 VAN 소켓으로 되돌려 보내기 위한 `FEP_SOURCE_CHANNEL_ID` 헤더를 메시지에 실어 보낸다.
 * 2. **타발 송신 전용 경로 (`fep-inbound-sender-*`)**:
 *    내부 승인계/계정계가 `FEP.INBOUND.RES.Q`로 응답을 내려주면(`FEP_SOURCE_CHANNEL_ID` 유지),
 *    송신 전용 스레드 풀이 해당 `channelId`의 VAN TCP 소켓을 찾아 즉시 회신한다.
 */
class StatelessInboundTcpToJmsBridge(
    private val tcpServer: FepTcpServer,
    private val requestPublisher: InboundJmsRequestPublisher,
    private val requestQueue: String = FepInboundEaiJmsProperties.DEFAULT_REQUEST_QUEUE,
    private val correlationIdExtractor: CorrelationIdExtractor? = FixedOffsetCorrelationIdExtractor(),
    private val messageCodec: JmsMessageCodec = JmsMessageCodec(),
    private val receiverThreads: Int = 2,
    private val senderThreads: Int = 2,
    private val receiveBufferCapacity: Int = 1024,
    private val sendBufferCapacity: Int = 1024,
    private val propagateCorrelationIdHeader: Boolean = true,
    private val fallbackSingleActiveChannel: Boolean = false,
    private val metrics: FepMetrics = FepMetrics.NOOP,
    private val onForwardedToEai: ((frame: InboundTcpFrame, threadName: String) -> Unit)? = null,
    private val onRepliedToExternal: ((channelId: String, payload: ByteArray, threadName: String) -> Unit)? = null,
) : InboundJmsResponseHandler, AutoCloseable {

    private val logger = LoggerFactory.getLogger(StatelessInboundTcpToJmsBridge::class.java)

    init {
        require(requestQueue.isNotBlank()) { "requestQueue must not be blank" }
        require(receiverThreads > 0) { "receiverThreads must be > 0, but was $receiverThreads" }
        require(senderThreads > 0) { "senderThreads must be > 0, but was $senderThreads" }
        require(receiveBufferCapacity > 0) { "receiveBufferCapacity must be > 0, but was $receiveBufferCapacity" }
        require(sendBufferCapacity > 0) { "sendBufferCapacity must be > 0, but was $sendBufferCapacity" }
    }

    private val receiverDispatcher = Executors.newFixedThreadPool(
        receiverThreads,
        namedDaemonThreadFactory("fep-inbound-receiver"),
    ).asCoroutineDispatcher()

    private val senderDispatcher = Executors.newFixedThreadPool(
        senderThreads,
        namedDaemonThreadFactory("fep-inbound-sender"),
    ).asCoroutineDispatcher()

    private val receiverScope = CoroutineScope(
        SupervisorJob() + receiverDispatcher + CoroutineName("fep-inbound-receiver-scope"),
    )

    private val senderScope = CoroutineScope(
        SupervisorJob() + senderDispatcher + CoroutineName("fep-inbound-sender-scope"),
    )

    private val inboundTcpChannel = Channel<InboundTcpFrame>(capacity = receiveBufferCapacity)
    private val sendBackpressureSemaphore = Semaphore(sendBufferCapacity)
    private val closed = AtomicBoolean(false)

    private val _forwardedToEaiCount = AtomicLong(0)
    private val _repliedToExternalCount = AtomicLong(0)
    private val _replyFailureCount = AtomicLong(0)
    private val _droppedInboundCount = AtomicLong(0)

    val forwardedToEaiCount: Long get() = _forwardedToEaiCount.get()
    val repliedToExternalCount: Long get() = _repliedToExternalCount.get()
    val replyFailureCount: Long get() = _replyFailureCount.get()
    val droppedInboundCount: Long get() = _droppedInboundCount.get()

    init {
        startReceiverWorkers()
        tcpServer.setInboundFrameListener { frame ->
            enqueueInboundTcpFrame(frame)
        }
        logger.info(
            "StatelessInboundTcpToJmsBridge initialized (receiverThreads={}, senderThreads={}, requestQueue={}).",
            receiverThreads,
            senderThreads,
            requestQueue,
        )
    }

    /**
     * 타발 송신 전용 진입점: 내부 승인계/계정계가 `FEP.INBOUND.RES.Q`로 내려준 응답을 받아
     * 송신 전용 스레드 풀(`fep-inbound-sender-*`)을 통해 원래 VAN TCP 소켓으로 회신한다.
     */
    override fun onJmsResponse(message: Message) {
        if (closed.get()) {
            logger.warn("Ignoring inbound JMS response because StatelessInboundTcpToJmsBridge is closed.")
            return
        }

        val sourceChannelId = runCatching {
            message.getStringProperty(JmsMessageCodec.HEADER_FEP_SOURCE_CHANNEL_ID)?.takeIf { it.isNotBlank() }
        }.getOrNull()

        val payload = try {
            messageCodec.extractPayload(message)
        } catch (ex: Throwable) {
            _replyFailureCount.incrementAndGet()
            logger.error("Failed to extract payload from inbound JMS response message.", ex)
            return
        }

        try {
            sendBackpressureSemaphore.acquire()
        } catch (ex: InterruptedException) {
            Thread.currentThread().interrupt()
            logger.warn("Interrupted while waiting for inbound reply send permit.")
            return
        }

        var launched = false
        try {
            if (closed.get()) return
            senderScope.launch {
                try {
                    val senderThread = Thread.currentThread().name
                    val targetChannelId = resolveTargetChannelId(sourceChannelId)
                    if (targetChannelId == null) {
                        _replyFailureCount.incrementAndGet()
                        metrics.recordEaiInboundMessage(FepMetrics.MODE_STATELESS, "reply_to_external", FepMetrics.OUTCOME_ERROR)
                        logger.warn(
                            "Cannot route inbound JMS response ({} bytes): missing {} header and no fallback channel available.",
                            payload.size,
                            JmsMessageCodec.HEADER_FEP_SOURCE_CHANNEL_ID,
                        )
                        return@launch
                    }

                    tcpServer.send(targetChannelId, payload)
                    _repliedToExternalCount.incrementAndGet()
                    metrics.recordEaiInboundMessage(FepMetrics.MODE_STATELESS, "reply_to_external", FepMetrics.OUTCOME_SUCCESS)
                    onRepliedToExternal?.invoke(targetChannelId, payload, senderThread)
                } catch (ex: CancellationException) {
                    throw ex
                } catch (ex: Throwable) {
                    _replyFailureCount.incrementAndGet()
                    metrics.recordEaiInboundMessage(FepMetrics.MODE_STATELESS, "reply_to_external", FepMetrics.OUTCOME_ERROR)
                    logger.warn(
                        "Failed to write inbound reply to channelId={} ({} bytes): {}",
                        sourceChannelId,
                        payload.size,
                        ex.message,
                    )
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

    private fun resolveTargetChannelId(headerChannelId: String?): String? {
        if (!headerChannelId.isNullOrBlank()) {
            return headerChannelId
        }
        if (fallbackSingleActiveChannel) {
            val active = tcpServer.activeChannelIds()
            if (active.size == 1) {
                return active.first()
            }
        }
        return null
    }

    private fun startReceiverWorkers() {
        repeat(receiverThreads) { idx ->
            receiverScope.launch(CoroutineName("fep-inbound-receiver-worker-$idx")) {
                for (frame in inboundTcpChannel) {
                    forwardFrameToEai(frame)
                }
            }
        }
    }

    private fun enqueueInboundTcpFrame(frame: InboundTcpFrame) {
        if (closed.get()) return
        val result = inboundTcpChannel.trySend(frame)
        if (result.isFailure) {
            _droppedInboundCount.incrementAndGet()
            metrics.recordEaiInboundMessage(FepMetrics.MODE_STATELESS, "forward_to_eai", FepMetrics.OUTCOME_DROPPED)
            logger.error(
                "Inbound TCP receive buffer (capacity={}) is full or closed; dropping {} byte frame from channelId={}.",
                receiveBufferCapacity,
                frame.payload.size,
                frame.channelId,
            )
        }
    }

    private suspend fun forwardFrameToEai(frame: InboundTcpFrame) {
        val receiverThread = Thread.currentThread().name
        val extractor = correlationIdExtractor
        val headerCorrelationId = if (propagateCorrelationIdHeader && extractor != null) {
            runCatching { extractor.extract(frame.payload) }.getOrNull()
        } else {
            null
        }

        try {
            requestPublisher.publishRequest(
                requestQueue = requestQueue,
                correlationId = headerCorrelationId,
                sourceChannelId = frame.channelId,
                payload = frame.payload,
            )
            _forwardedToEaiCount.incrementAndGet()
            metrics.recordEaiInboundMessage(FepMetrics.MODE_STATELESS, "forward_to_eai", FepMetrics.OUTCOME_SUCCESS)
            onForwardedToEai?.invoke(frame, receiverThread)
        } catch (ex: CancellationException) {
            throw ex
        } catch (ex: Throwable) {
            metrics.recordEaiInboundMessage(FepMetrics.MODE_STATELESS, "forward_to_eai", FepMetrics.OUTCOME_ERROR)
            logger.error(
                "Failed to publish inbound TCP request from channelId={} to {} ({} bytes).",
                frame.channelId,
                requestQueue,
                frame.payload.size,
                ex,
            )
        }
    }

    @PreDestroy
    override fun close() {
        if (closed.compareAndSet(false, true)) {
            logger.info("Shutting down StatelessInboundTcpToJmsBridge...")
            tcpServer.setInboundFrameListener(null)
            inboundTcpChannel.close()
            receiverScope.cancel()
            senderScope.cancel()
            receiverDispatcher.close()
            senderDispatcher.close()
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
