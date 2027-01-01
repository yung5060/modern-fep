package com.modern.fep.eai.jms.inbound

import com.modern.fep.eai.jms.JmsMessageCodec
import com.modern.fep.metrics.FepMetrics
import com.modern.fep.tcp.client.PendingRequestRegistry
import com.modern.fep.tcp.exception.FepDuplicateCorrelationIdException
import com.modern.fep.tcp.exception.FepFrameException
import com.modern.fep.tcp.protocol.CorrelationIdExtractor
import com.modern.fep.tcp.protocol.FixedOffsetCorrelationIdExtractor
import com.modern.fep.tcp.server.FepTcpServer
import com.modern.fep.tcp.server.InboundTcpFrame
import jakarta.annotation.PreDestroy
import jakarta.jms.Message
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withTimeout
import org.slf4j.LoggerFactory
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * 타발(Inbound) 거래용 GUID 기반 Stateful 브리지 (`mode=STATEFUL`).
 *
 * 대외기관/VAN으로부터 TCP 전문을 수신하면:
 * 1. `PendingRequestRegistry`에 거래고유번호(Correlation ID)를 선등록하고 `FEP.INBOUND.REQ.Q`로 발행한다.
 * 2. 코루틴이 `withTimeout(requestTimeout)`으로 내부 승인계/계정계 응답(`FEP.INBOUND.RES.Q`)을 비동기 대기한다.
 * 3. 응답이 도착하면 원래 요청이 유입된 VAN 소켓(`frame.channelId`)으로 정확히 회신한다.
 * 4. 내부 시스템이 지연되어 타임아웃이 발생하면 레지스트리를 정리하고,
 *    [timeoutResponseFactory]가 제공된 경우 VAN으로 자동 타임아웃/거절 전문을 회신한다.
 */
class StatefulInboundTcpToJmsBridge(
    private val tcpServer: FepTcpServer,
    private val requestPublisher: InboundJmsRequestPublisher,
    private val requestQueue: String = FepInboundEaiJmsProperties.DEFAULT_REQUEST_QUEUE,
    private val correlationIdExtractor: CorrelationIdExtractor = FixedOffsetCorrelationIdExtractor(),
    private val messageCodec: JmsMessageCodec = JmsMessageCodec(),
    private val maxInFlightRequests: Int = 256,
    private val requestTimeout: Duration = 10.seconds,
    private val timeoutResponseFactory: InboundTimeoutResponseFactory? = null,
    private val metrics: FepMetrics = FepMetrics.NOOP,
) : InboundJmsResponseHandler, AutoCloseable {

    private val logger = LoggerFactory.getLogger(StatefulInboundTcpToJmsBridge::class.java)

    init {
        require(requestQueue.isNotBlank()) { "requestQueue must not be blank" }
        require(maxInFlightRequests > 0) { "maxInFlightRequests must be > 0, but was $maxInFlightRequests" }
        require(requestTimeout > Duration.ZERO) { "requestTimeout must be positive: $requestTimeout" }
    }

    private val bridgeScope = CoroutineScope(
        SupervisorJob() + Dispatchers.Default + CoroutineName("fep-inbound-stateful-bridge"),
    )
    private val inFlightSemaphore = Semaphore(maxInFlightRequests)
    private val pendingRequests = PendingRequestRegistry()
    private val closed = AtomicBoolean(false)

    private val _completedCount = AtomicLong(0)
    private val _timeoutCount = AtomicLong(0)
    private val _unmatchedResponseCount = AtomicLong(0)

    val pendingRequestCount: Int get() = pendingRequests.size
    val completedCount: Long get() = _completedCount.get()
    val timeoutCount: Long get() = _timeoutCount.get()
    val unmatchedResponseCount: Long get() = _unmatchedResponseCount.get()

    init {
        metrics.bindEaiInboundPendingGauge(FepMetrics.MODE_STATEFUL) { pendingRequestCount }
        tcpServer.setInboundFrameListener { frame ->
            onTcpInboundFrame(frame)
        }
        logger.info(
            "StatefulInboundTcpToJmsBridge initialized (maxInFlightRequests={}, requestTimeout={}, requestQueue={}).",
            maxInFlightRequests,
            requestTimeout,
            requestQueue,
        )
    }

    /**
     * Netty EventLoop에서 호출되므로 즉시 코루틴으로 넘기고 반환한다(논블로킹).
     */
    private fun onTcpInboundFrame(frame: InboundTcpFrame) {
        if (closed.get()) return
        bridgeScope.launch {
            inFlightSemaphore.withPermit {
                processInboundTransaction(frame)
            }
        }
    }

    private suspend fun processInboundTransaction(frame: InboundTcpFrame) {
        val startedAt = System.nanoTime()
        val correlationId = try {
            correlationIdExtractor.extract(frame.payload)
        } catch (ex: FepFrameException) {
            metrics.recordEaiInboundMessage(
                mode = FepMetrics.MODE_STATEFUL,
                direction = "roundtrip",
                outcome = FepMetrics.OUTCOME_FRAME_ERROR,
                durationNanos = System.nanoTime() - startedAt,
            )
            logger.warn(
                "Failed to extract correlationId from inbound TCP frame on channelId={} ({} bytes): {}",
                frame.channelId,
                frame.payload.size,
                ex.message,
            )
            return
        }

        val deferred = try {
            pendingRequests.register(correlationId)
        } catch (ex: FepDuplicateCorrelationIdException) {
            metrics.recordEaiInboundMessage(
                mode = FepMetrics.MODE_STATEFUL,
                direction = "roundtrip",
                outcome = FepMetrics.OUTCOME_DUPLICATE_ID,
                durationNanos = System.nanoTime() - startedAt,
            )
            logger.warn(
                "Duplicate inbound correlationId={} from channelId={}; rejecting duplicate request.",
                correlationId,
                frame.channelId,
            )
            return
        }

        try {
            requestPublisher.publishRequest(
                requestQueue = requestQueue,
                correlationId = correlationId,
                sourceChannelId = frame.channelId,
                payload = frame.payload,
            )

            val responsePayload = withTimeout(requestTimeout) {
                deferred.await()
            }

            val durationNanos = System.nanoTime() - startedAt
            tcpServer.send(
                channelId = frame.channelId,
                payload = responsePayload,
                elapsedMs = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(durationNanos),
            )
            _completedCount.incrementAndGet()
            metrics.recordEaiInboundMessage(
                mode = FepMetrics.MODE_STATEFUL,
                direction = "roundtrip",
                outcome = FepMetrics.OUTCOME_SUCCESS,
                durationNanos = durationNanos,
            )
        } catch (ex: TimeoutCancellationException) {
            _timeoutCount.incrementAndGet()
            metrics.recordEaiInboundMessage(
                mode = FepMetrics.MODE_STATEFUL,
                direction = "roundtrip",
                outcome = FepMetrics.OUTCOME_TIMEOUT,
                durationNanos = System.nanoTime() - startedAt,
            )
            logger.warn(
                "Inbound transaction timed out after {} waiting for internal EAI response (correlationId={}, channelId={}).",
                requestTimeout,
                correlationId,
                frame.channelId,
            )
            val timeoutReply = timeoutResponseFactory?.createTimeoutResponse(frame.payload, correlationId)
            if (timeoutReply != null) {
                val timeoutElapsedMs = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt)
                runCatching { tcpServer.send(frame.channelId, timeoutReply, elapsedMs = timeoutElapsedMs) }
                    .onFailure { sendEx ->
                        logger.warn(
                            "Failed to send timeout response to channelId={} (correlationId={}): {}",
                            frame.channelId,
                            correlationId,
                            sendEx.message,
                        )
                    }
            }
        } catch (ex: CancellationException) {
            throw ex
        } catch (ex: Throwable) {
            metrics.recordEaiInboundMessage(
                mode = FepMetrics.MODE_STATEFUL,
                direction = "roundtrip",
                outcome = FepMetrics.OUTCOME_ERROR,
                durationNanos = System.nanoTime() - startedAt,
            )
            logger.warn(
                "Inbound transaction failed (correlationId={}, channelId={}): {}",
                correlationId,
                frame.channelId,
                ex.message,
            )
        } finally {
            pendingRequests.remove(correlationId, deferred)
        }
    }

    /**
     * 내부 승인계/계정계가 `FEP.INBOUND.RES.Q`로 내려준 응답을 받아
     * 대기 중인 코루틴([PendingRequestRegistry])을 즉시 재개시킨다.
     */
    override fun onJmsResponse(message: Message) {
        if (closed.get()) return

        val headerCorrelationId = runCatching {
            message.jmsCorrelationID?.takeIf { it.isNotBlank() }
        }.getOrNull()

        val payload = try {
            messageCodec.extractPayload(message)
        } catch (ex: Throwable) {
            logger.error("Failed to extract payload from stateful inbound JMS response.", ex)
            return
        }

        val correlationId = headerCorrelationId ?: runCatching {
            correlationIdExtractor.extract(payload)
        }.getOrNull()

        if (correlationId == null) {
            _unmatchedResponseCount.incrementAndGet()
            logger.warn("Received stateful inbound JMS response without correlationId ({} bytes).", payload.size)
            return
        }

        val matched = pendingRequests.complete(correlationId, payload)
        if (!matched) {
            _unmatchedResponseCount.incrementAndGet()
            logger.warn(
                "Received unmatched or late internal EAI response for correlationId={} ({} bytes).",
                correlationId,
                payload.size,
            )
        }
    }

    @PreDestroy
    override fun close() {
        if (closed.compareAndSet(false, true)) {
            logger.info("Shutting down StatefulInboundTcpToJmsBridge...")
            tcpServer.setInboundFrameListener(null)
            pendingRequests.failAll(CancellationException("StatefulInboundTcpToJmsBridge is shutting down"))
            bridgeScope.cancel()
        }
    }
}
