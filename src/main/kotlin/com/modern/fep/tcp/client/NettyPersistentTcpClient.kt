package com.modern.fep.tcp.client

import com.modern.fep.metrics.FepMetrics
import com.modern.fep.tcp.exception.FepConnectionClosedException
import com.modern.fep.txlog.FepTxLogDirection
import com.modern.fep.txlog.FepTxLogEvent
import com.modern.fep.txlog.FepTxLogPublisher
import com.modern.fep.tcp.exception.FepDuplicateCorrelationIdException
import com.modern.fep.tcp.exception.FepNotConnectedException
import com.modern.fep.tcp.exception.FepRequestTimeoutException
import com.modern.fep.tcp.protocol.AsciiLengthFieldFramingStrategy
import com.modern.fep.tcp.protocol.CorrelationIdExtractor
import com.modern.fep.tcp.protocol.FixedOffsetCorrelationIdExtractor
import com.modern.fep.tcp.protocol.FixedPayloadHeartbeatProtocol
import com.modern.fep.tcp.protocol.FramingStrategy
import com.modern.fep.tcp.protocol.HeartbeatProtocol
import io.netty.bootstrap.Bootstrap
import io.netty.channel.Channel
import io.netty.channel.ChannelHandlerContext
import io.netty.channel.ChannelInitializer
import io.netty.channel.ChannelOption
import io.netty.channel.EventLoopGroup
import io.netty.channel.MultiThreadIoEventLoopGroup
import io.netty.channel.SimpleChannelInboundHandler
import io.netty.channel.nio.NioIoHandler
import io.netty.channel.socket.SocketChannel
import io.netty.channel.socket.nio.NioSocketChannel
import io.netty.handler.timeout.IdleState
import io.netty.handler.timeout.IdleStateEvent
import io.netty.handler.timeout.IdleStateHandler
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration

/**
 * Netty 4.2 + Kotlin Coroutines 기반 대외기관 접속용 연결 유지형(Persistent) TCP Client 구현체.
 *
 * 주요 특징:
 * - 단일 상시 TCP 연결 위에서 거래고유번호(Correlation ID) 기반 비동기 멀티플렉싱 요청-응답 처리
 * - 단일 코루틴 연결 감독 루프를 통한 중복 소켓 방지 및 Exponential Backoff 자동 재연결
 * - Netty [IdleStateHandler] 기반 Write Idle 시 Heartbeat 송신 및 Read Idle 시 좀비 연결 자동 절단
 * - 요청별 `withTimeout` 제어, 타임아웃 시 자동 정리, 소켓 단절 시 대기 요청 즉시 Fail-Fast
 */
class NettyPersistentTcpClient(
    val config: FepTcpClientConfig,
    private val framingStrategy: FramingStrategy = AsciiLengthFieldFramingStrategy(),
    private val correlationIdExtractor: CorrelationIdExtractor = FixedOffsetCorrelationIdExtractor(),
    private val heartbeatProtocol: HeartbeatProtocol = FixedPayloadHeartbeatProtocol(),
    private val backoffPolicy: ExponentialBackoffPolicy = ExponentialBackoffPolicy(config.reconnect),
    private val metrics: FepMetrics = FepMetrics.NOOP,
    private val txLogPublisher: FepTxLogPublisher = FepTxLogPublisher.NOOP,
    private val onHeartbeatSent: (() -> Unit)? = null,
    private val onHeartbeatReceived: (() -> Unit)? = null,
    private val onUnmatchedMessage: ((ByteArray) -> Unit)? = null,
) : FepTcpClient {

    private val logger = LoggerFactory.getLogger(NettyPersistentTcpClient::class.java)

    private val eventLoopGroup: EventLoopGroup =
        MultiThreadIoEventLoopGroup(config.ioThreads, NioIoHandler.newFactory())

    private val clientScope: CoroutineScope =
        CoroutineScope(SupervisorJob() + Dispatchers.Default + CoroutineName("fep-tcp-client-${config.name}"))

    private val pendingRequests = PendingRequestRegistry()
    private val activeChannel = AtomicReference<Channel?>(null)
    private val inboundMessageListener = AtomicReference<((ByteArray) -> Unit)?>(null)
    private val started = AtomicBoolean(false)
    private val closed = AtomicBoolean(false)
    private val supervisorJob = AtomicReference<Job?>(null)

    private val _state = MutableStateFlow(ConnectionState.DISCONNECTED)
    override val state: StateFlow<ConnectionState> = _state.asStateFlow()

    override val name: String
        get() = config.name

    override val isConnected: Boolean
        get() = activeChannel.get()?.isActive == true && _state.value == ConnectionState.CONNECTED

    override val pendingRequestCount: Int
        get() = pendingRequests.size

    init {
        metrics.bindTcpClientGauges(
            clientName = config.name,
            isConnectedSupplier = { isConnected },
            pendingRequestsSupplier = { pendingRequestCount },
        )
    }

    override fun start() {
        check(!closed.get()) { "FEP TCP client '${config.name}' is already closed and cannot be restarted." }
        if (!started.compareAndSet(false, true)) {
            return
        }

        logger.info(
            "[{}] Starting persistent TCP client targeting {}:{}",
            config.name,
            config.host,
            config.port,
        )

        val job = clientScope.launch {
            runConnectionSupervisorLoop()
        }
        supervisorJob.set(job)
    }

    override suspend fun awaitConnected(timeout: Duration) {
        if (isConnected) return
        if (closed.get()) {
            throw FepConnectionClosedException("FEP TCP client '${config.name}' is closed.")
        }

        try {
            withTimeout(timeout) {
                val reached = _state.first {
                    (it == ConnectionState.CONNECTED && activeChannel.get()?.isActive == true) ||
                        it == ConnectionState.CLOSED
                }
                if (reached == ConnectionState.CLOSED) {
                    throw FepConnectionClosedException("FEP TCP client '${config.name}' was closed while awaiting connection.")
                }
            }
        } catch (ex: TimeoutCancellationException) {
            throw FepNotConnectedException(
                "Timed out after $timeout waiting for FEP TCP client '${config.name}' to connect to ${config.host}:${config.port} (state=${_state.value}).",
                ex,
            )
        }
    }

    override suspend fun send(payload: ByteArray, timeout: Duration?): ByteArray {
        val correlationId = correlationIdExtractor.extract(payload)
        return send(correlationId = correlationId, payload = payload, timeout = timeout)
    }

    override suspend fun send(correlationId: String, payload: ByteArray, timeout: Duration?): ByteArray {
        val effectiveTimeout = timeout ?: config.requestTimeout
        require(effectiveTimeout > Duration.ZERO) { "timeout must be positive: $effectiveTimeout" }
        val startedAt = System.nanoTime()

        if (closed.get()) {
            metrics.recordTcpClientRequest(config.name, FepMetrics.MODE_STATEFUL, FepMetrics.OUTCOME_CONNECTION_CLOSED)
            throw FepConnectionClosedException("FEP TCP client '${config.name}' is closed.")
        }

        val channel = activeChannel.get()?.takeIf { it.isActive }
        if (channel == null) {
            metrics.recordTcpClientRequest(config.name, FepMetrics.MODE_STATEFUL, FepMetrics.OUTCOME_NOT_CONNECTED)
            throw FepNotConnectedException(
                "FEP TCP client '${config.name}' is not connected to ${config.host}:${config.port} (state=${_state.value}).",
            )
        }

        // 응답이 송신 직후 도착하는 경합(race condition)을 막기 위해 writeAndFlush 이전에 먼저 등록한다.
        val deferred = try {
            pendingRequests.register(correlationId)
        } catch (ex: FepDuplicateCorrelationIdException) {
            metrics.recordTcpClientRequest(config.name, FepMetrics.MODE_STATEFUL, FepMetrics.OUTCOME_DUPLICATE_ID)
            throw ex
        }

        try {
            val channelId = channel.id().asShortText()
            try {
                channel.writeAndFlush(payload).awaitChannelFuture()
                publishTxLog(
                    direction = FepTxLogDirection.OUTBOUND_REQ,
                    payload = payload,
                    guid = correlationId,
                    channelId = channelId,
                )
            } catch (ex: CancellationException) {
                throw ex
            } catch (ex: Throwable) {
                metrics.recordTcpClientRequest(
                    config.name,
                    FepMetrics.MODE_STATEFUL,
                    FepMetrics.OUTCOME_CONNECTION_CLOSED,
                    System.nanoTime() - startedAt,
                )
                throw FepConnectionClosedException(
                    "Failed to write telegram for correlationId=$correlationId on client '${config.name}'.",
                    ex,
                )
            }

            return try {
                val response = withTimeout(effectiveTimeout) {
                    deferred.await()
                }
                val durationNanos = System.nanoTime() - startedAt
                metrics.recordTcpClientRequest(
                    config.name,
                    FepMetrics.MODE_STATEFUL,
                    FepMetrics.OUTCOME_SUCCESS,
                    durationNanos,
                )
                publishTxLog(
                    direction = FepTxLogDirection.OUTBOUND_RES,
                    payload = response,
                    guid = correlationId,
                    channelId = channelId,
                    elapsedMs = TimeUnit.NANOSECONDS.toMillis(durationNanos),
                )
                response
            } catch (ex: TimeoutCancellationException) {
                metrics.recordTcpClientRequest(
                    config.name,
                    FepMetrics.MODE_STATEFUL,
                    FepMetrics.OUTCOME_TIMEOUT,
                    System.nanoTime() - startedAt,
                )
                throw FepRequestTimeoutException(correlationId, effectiveTimeout, ex)
            } catch (ex: FepConnectionClosedException) {
                metrics.recordTcpClientRequest(
                    config.name,
                    FepMetrics.MODE_STATEFUL,
                    FepMetrics.OUTCOME_CONNECTION_CLOSED,
                    System.nanoTime() - startedAt,
                )
                throw ex
            }
        } finally {
            pendingRequests.remove(correlationId, deferred)
        }
    }

    override suspend fun sendFireAndForget(payload: ByteArray) {
        if (closed.get()) {
            metrics.recordTcpClientRequest(config.name, FepMetrics.MODE_STATELESS, FepMetrics.OUTCOME_CONNECTION_CLOSED)
            throw FepConnectionClosedException("FEP TCP client '${config.name}' is closed.")
        }

        val channel = activeChannel.get()?.takeIf { it.isActive }
        if (channel == null) {
            metrics.recordTcpClientRequest(config.name, FepMetrics.MODE_STATELESS, FepMetrics.OUTCOME_NOT_CONNECTED)
            throw FepNotConnectedException(
                "FEP TCP client '${config.name}' is not connected to ${config.host}:${config.port} (state=${_state.value}).",
            )
        }

        try {
            channel.writeAndFlush(payload).awaitChannelFuture()
            metrics.recordTcpClientRequest(config.name, FepMetrics.MODE_STATELESS, FepMetrics.OUTCOME_SUCCESS)
            publishTxLog(
                direction = FepTxLogDirection.OUTBOUND_REQ,
                payload = payload,
                guid = extractGuidOrNull(payload),
                channelId = channel.id().asShortText(),
            )
        } catch (ex: CancellationException) {
            throw ex
        } catch (ex: Throwable) {
            metrics.recordTcpClientRequest(config.name, FepMetrics.MODE_STATELESS, FepMetrics.OUTCOME_CONNECTION_CLOSED)
            throw FepConnectionClosedException(
                "Failed to write fire-and-forget telegram (${payload.size} bytes) on client '${config.name}'.",
                ex,
            )
        }
    }

    override fun setInboundMessageListener(listener: ((ByteArray) -> Unit)?) {
        inboundMessageListener.set(listener)
    }

    override suspend fun stop() {
        if (!closed.compareAndSet(false, true)) {
            return
        }

        logger.info("[{}] Stopping persistent TCP client...", config.name)
        _state.value = ConnectionState.CLOSED

        supervisorJob.getAndSet(null)?.cancel()

        val shutdownCause = FepConnectionClosedException("FEP TCP client '${config.name}' is shutting down.")
        val failedCount = pendingRequests.failAll(shutdownCause)
        if (failedCount > 0) {
            logger.warn("[{}] Failed {} pending request(s) due to client shutdown.", config.name, failedCount)
        }

        val channel = activeChannel.getAndSet(null)
        withContext(NonCancellable) {
            if (channel != null && channel.isOpen) {
                runCatching { channel.close().awaitChannelFuture() }
                    .onFailure { logger.debug("[{}] Error while closing channel during stop", config.name, it) }
            }

            clientScope.cancel()

            runCatching { eventLoopGroup.shutdownGracefully(0, 2, TimeUnit.SECONDS).awaitNetty() }
                .onFailure { logger.warn("[{}] Error while shutting down Netty EventLoopGroup", config.name, it) }
        }

        logger.info("[{}] Persistent TCP client stopped.", config.name)
    }

    override fun close() {
        if (!closed.compareAndSet(false, true)) {
            return
        }

        logger.info("[{}] Closing persistent TCP client synchronously...", config.name)
        _state.value = ConnectionState.CLOSED

        supervisorJob.getAndSet(null)?.cancel()
        pendingRequests.failAll(FepConnectionClosedException("FEP TCP client '${config.name}' is closing."))
        activeChannel.getAndSet(null)?.close()
        clientScope.cancel()
        eventLoopGroup.shutdownGracefully(0, 2, TimeUnit.SECONDS)
    }

    private suspend fun runConnectionSupervisorLoop() {
        var attempt = 0
        var hasConnectedBefore = false

        while (clientScope.isActive && !closed.get()) {
            _state.value = if (attempt == 0 && !hasConnectedBefore) {
                ConnectionState.CONNECTING
            } else {
                ConnectionState.RECONNECTING
            }

            val channel = tryConnect()
            if (channel != null) {
                hasConnectedBefore = true
                attempt = 0

                try {
                    channel.closeFuture().awaitChannelFuture()
                } catch (ex: CancellationException) {
                    if (channel.isOpen) {
                        channel.close()
                    }
                    throw ex
                } finally {
                    handleChannelDisconnected(channel, "Connection closed by peer or local shutdown")
                }

                if (closed.get() || !config.reconnect.enabled) {
                    if (!closed.get()) {
                        _state.value = ConnectionState.DISCONNECTED
                    }
                    break
                }

                // 연결 단절 직후 즉시 스핀 재연결하지 않고 1차 백오프 후 재접속한다.
                attempt = 1
                _state.value = ConnectionState.RECONNECTING
                metrics.recordTcpClientReconnectAttempt(config.name)
                val reconnectDelay = backoffPolicy.nextDelay(attempt)
                logger.info(
                    "[{}] Connection lost. Scheduling reconnect attempt #{} in {}...",
                    config.name,
                    attempt,
                    reconnectDelay,
                )
                delay(reconnectDelay)
            } else {
                if (closed.get() || !config.reconnect.enabled) {
                    if (!closed.get()) {
                        _state.value = ConnectionState.DISCONNECTED
                    }
                    break
                }

                attempt++
                val maxAttempts = config.reconnect.maxAttempts
                if (maxAttempts != null && attempt > maxAttempts) {
                    logger.error(
                        "[{}] Reached max reconnect attempts ({}). Stopping reconnection.",
                        config.name,
                        maxAttempts,
                    )
                    _state.value = ConnectionState.DISCONNECTED
                    break
                }

                _state.value = ConnectionState.RECONNECTING
                metrics.recordTcpClientReconnectAttempt(config.name)
                val reconnectDelay = backoffPolicy.nextDelay(attempt)
                logger.warn(
                    "[{}] Failed to connect to {}:{}. Retrying attempt #{} in {}...",
                    config.name,
                    config.host,
                    config.port,
                    attempt,
                    reconnectDelay,
                )
                delay(reconnectDelay)
            }
        }
    }

    private suspend fun tryConnect(): Channel? {
        val bootstrap = Bootstrap()
            .group(eventLoopGroup)
            .channel(NioSocketChannel::class.java)
            .option(ChannelOption.TCP_NODELAY, config.tcpNoDelay)
            .option(ChannelOption.SO_KEEPALIVE, config.keepAlive)
            .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, config.connectTimeout.inWholeMilliseconds.toInt())
            .handler(object : ChannelInitializer<SocketChannel>() {
                override fun initChannel(ch: SocketChannel) {
                    val pipeline = ch.pipeline()
                    if (config.heartbeat.enabled) {
                        pipeline.addLast(
                            "idleStateHandler",
                            IdleStateHandler(
                                config.heartbeat.readerIdleTimeout.inWholeMilliseconds,
                                config.heartbeat.writerIdleTimeout.inWholeMilliseconds,
                                0L,
                                TimeUnit.MILLISECONDS,
                            ),
                        )
                    }
                    pipeline.addLast("frameDecoder", framingStrategy.createDecoder())
                    pipeline.addLast("frameEncoder", framingStrategy.createEncoder())
                    pipeline.addLast("fepInboundHandler", FepClientInboundHandler())
                }
            })

        return try {
            val channel = bootstrap.connect(config.host, config.port).awaitConnect()
            if (closed.get()) {
                channel.close()
                null
            } else {
                channel
            }
        } catch (ex: CancellationException) {
            throw ex
        } catch (ex: Throwable) {
            logger.debug(
                "[{}] TCP connect attempt to {}:{} failed: {}",
                config.name,
                config.host,
                config.port,
                ex.message,
            )
            null
        }
    }

    private fun handleChannelDisconnected(channel: Channel, reason: String) {
        val cleared = activeChannel.compareAndSet(channel, null)
        if (cleared && !closed.get()) {
            val nextState = if (config.reconnect.enabled) {
                ConnectionState.RECONNECTING
            } else {
                ConnectionState.DISCONNECTED
            }
            _state.compareAndSet(ConnectionState.CONNECTED, nextState)
        }
        val cause = FepConnectionClosedException(
            "FEP TCP client '${config.name}' disconnected from ${config.host}:${config.port}: $reason",
        )
        val failedCount = pendingRequests.failAll(cause)
        if (failedCount > 0) {
            logger.warn(
                "[{}] Connection dropped ({}). Fail-fast applied to {} pending request(s).",
                config.name,
                reason,
                failedCount,
            )
        }
    }

    private fun extractGuidOrNull(payload: ByteArray): String? =
        runCatching { correlationIdExtractor.extract(payload) }.getOrNull()

    private fun publishTxLog(
        direction: FepTxLogDirection,
        payload: ByteArray,
        guid: String?,
        channelId: String?,
        elapsedMs: Long? = null,
    ) {
        if (txLogPublisher === FepTxLogPublisher.NOOP) return
        runCatching {
            txLogPublisher.publish(
                FepTxLogEvent(
                    direction = direction,
                    payload = payload,
                    guid = guid,
                    channelId = channelId,
                    eventTimeMs = System.currentTimeMillis(),
                    elapsedMs = elapsedMs,
                ),
            )
        }.onFailure { ex ->
            logger.debug("[{}] TxLog publish error isolated (direction={}): {}", config.name, direction, ex.message)
        }
    }

    private inner class FepClientInboundHandler : SimpleChannelInboundHandler<ByteArray>() {

        override fun channelActive(ctx: ChannelHandlerContext) {
            if (closed.get()) {
                ctx.close()
                return
            }
            activeChannel.set(ctx.channel())
            _state.value = ConnectionState.CONNECTED
            logger.info(
                "[{}] Connected to {}:{} (channelId={})",
                config.name,
                config.host,
                config.port,
                ctx.channel().id().asShortText(),
            )
            super.channelActive(ctx)
        }

        override fun channelRead0(ctx: ChannelHandlerContext, msg: ByteArray) {
            if (heartbeatProtocol.isHeartbeatResponse(msg)) {
                logger.debug("[{}] Received heartbeat response ({} bytes).", config.name, msg.size)
                metrics.recordTcpClientHeartbeat(config.name, "received")
                onHeartbeatReceived?.invoke()
                return
            }

            val heartbeatAck = heartbeatProtocol.createHeartbeatAck(msg)
            if (heartbeatAck != null) {
                logger.debug("[{}] Received incoming heartbeat request; sending ack.", config.name)
                ctx.writeAndFlush(heartbeatAck)
                return
            }

            // Stateful 대기 요청이 있는 경우에만 거래고유번호 기반 매칭을 우선 시도한다.
            if (pendingRequests.size > 0) {
                val correlationId = try {
                    correlationIdExtractor.extract(msg)
                } catch (ex: Throwable) {
                    logger.warn(
                        "[{}] Failed to extract correlationId from inbound message ({} bytes): {}",
                        config.name,
                        msg.size,
                        ex.message,
                    )
                    dispatchToInboundOrUnmatched(ctx, msg, guid = null)
                    return
                }

                if (pendingRequests.complete(correlationId, msg)) {
                    return
                }
            }

            // Stateless 수신 리스너가 등록되어 있으면 GUID 바인딩 없이 즉시 위임한다.
            dispatchToInboundOrUnmatched(ctx, msg, guid = extractGuidOrNull(msg))
        }

        private fun dispatchToInboundOrUnmatched(ctx: ChannelHandlerContext, msg: ByteArray, guid: String?) {
            publishTxLog(
                direction = FepTxLogDirection.OUTBOUND_RES,
                payload = msg,
                guid = guid,
                channelId = ctx.channel().id().asShortText(),
            )
            val listener = inboundMessageListener.get()
            if (listener != null) {
                listener(msg)
                return
            }

            logger.warn(
                "[{}] Received unmatched inbound message ({} bytes) with no pending request or inbound listener.",
                config.name,
                msg.size,
            )
            onUnmatchedMessage?.invoke(msg)
        }

        override fun userEventTriggered(ctx: ChannelHandlerContext, evt: Any) {
            if (evt is IdleStateEvent) {
                when (evt.state()) {
                    IdleState.WRITER_IDLE -> {
                        val heartbeatRequest = heartbeatProtocol.createHeartbeatRequest()
                        if (heartbeatRequest != null) {
                            logger.debug("[{}] Writer idle detected; sending heartbeat request.", config.name)
                            ctx.writeAndFlush(heartbeatRequest).addListener { future ->
                                if (future.isSuccess) {
                                    metrics.recordTcpClientHeartbeat(config.name, "sent")
                                    onHeartbeatSent?.invoke()
                                } else {
                                    logger.warn(
                                        "[{}] Failed to send heartbeat request; closing channel.",
                                        config.name,
                                        future.cause(),
                                    )
                                    ctx.close()
                                }
                            }
                        }
                    }

                    IdleState.READER_IDLE -> {
                        logger.warn(
                            "[{}] Reader idle timeout ({}) exceeded. Assuming stale/zombie connection and closing channel.",
                            config.name,
                            config.heartbeat.readerIdleTimeout,
                        )
                        ctx.close()
                    }

                    else -> Unit
                }
                return
            }
            super.userEventTriggered(ctx, evt)
        }

        override fun channelInactive(ctx: ChannelHandlerContext) {
            handleChannelDisconnected(ctx.channel(), "Channel inactive")
            super.channelInactive(ctx)
        }

        @Deprecated("Deprecated in ChannelInboundHandlerAdapter")
        override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
            logger.error(
                "[{}] Unhandled pipeline exception on channelId={}; closing channel.",
                config.name,
                ctx.channel().id().asShortText(),
                cause,
            )
            handleChannelDisconnected(ctx.channel(), cause.message ?: cause::class.simpleName.orEmpty())
            ctx.close()
        }
    }
}
