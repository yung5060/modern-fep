package com.modern.fep.tcp.server

import com.modern.fep.metrics.FepMetrics
import com.modern.fep.tcp.client.awaitChannelFuture
import com.modern.fep.tcp.client.awaitNetty
import com.modern.fep.tcp.exception.FepConnectionClosedException
import com.modern.fep.tcp.exception.FepNotConnectedException
import com.modern.fep.tcp.protocol.AsciiLengthFieldFramingStrategy
import com.modern.fep.tcp.protocol.CorrelationIdExtractor
import com.modern.fep.tcp.protocol.FixedOffsetCorrelationIdExtractor
import com.modern.fep.tcp.protocol.FixedPayloadHeartbeatProtocol
import com.modern.fep.tcp.protocol.FramingStrategy
import com.modern.fep.tcp.protocol.HeartbeatProtocol
import com.modern.fep.txlog.FepTxLogDirection
import com.modern.fep.txlog.FepTxLogEvent
import com.modern.fep.txlog.FepTxLogPublisher
import io.netty.bootstrap.ServerBootstrap
import io.netty.channel.Channel
import io.netty.channel.ChannelHandlerContext
import io.netty.channel.ChannelInitializer
import io.netty.channel.ChannelOption
import io.netty.channel.EventLoopGroup
import io.netty.channel.MultiThreadIoEventLoopGroup
import io.netty.channel.SimpleChannelInboundHandler
import io.netty.channel.nio.NioIoHandler
import io.netty.channel.socket.SocketChannel
import io.netty.channel.socket.nio.NioServerSocketChannel
import io.netty.handler.timeout.IdleState
import io.netty.handler.timeout.IdleStateEvent
import io.netty.handler.timeout.IdleStateHandler
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import java.net.InetSocketAddress
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration

/**
 * Netty 4.2 + Kotlin Coroutines 기반 타발(Inbound) 연결 유지형 TCP Server 구현체.
 *
 * 주요 특징:
 * - 다수 VAN/대외기관 클라이언트의 상시 TCP 접속을 동시에 수용하고 `channelId`별 활성 세션 테이블로 관리
 * - [FramingStrategy] 기반 패킷 분할(Half-Packet)·병합(Sticky-Packet) 안전 디코딩
 * - [HeartbeatProtocol.createHeartbeatAck]로 VAN의 폴링(`PING`) 요청에 즉시 `PONG` 자동 응답
 * - Netty [IdleStateHandler] 기반 `READER_IDLE` 초과 시 좀비 클라이언트 소켓 자동 정리
 */
class NettyPersistentTcpServer(
    val config: FepTcpServerConfig,
    private val framingStrategy: FramingStrategy = AsciiLengthFieldFramingStrategy(),
    private val heartbeatProtocol: HeartbeatProtocol = FixedPayloadHeartbeatProtocol(),
    private val metrics: FepMetrics = FepMetrics.NOOP,
    private val correlationIdExtractor: CorrelationIdExtractor = FixedOffsetCorrelationIdExtractor(),
    private val txLogPublisher: FepTxLogPublisher = FepTxLogPublisher.NOOP,
    private val onHeartbeatAckSent: ((channelId: String) -> Unit)? = null,
    private val onIdleClientEvicted: ((channelId: String) -> Unit)? = null,
) : FepTcpServer {

    private val logger = LoggerFactory.getLogger(NettyPersistentTcpServer::class.java)

    private val _state = MutableStateFlow(TcpServerState.STOPPED)
    override val state: StateFlow<TcpServerState> = _state.asStateFlow()

    private val activeChannels = ConcurrentHashMap<String, Channel>()
    private val inboundFrameListener = AtomicReference<((InboundTcpFrame) -> Unit)?>(null)
    private val channelInactiveListener = AtomicReference<((String) -> Unit)?>(null)

    @Volatile
    private var bossGroup: EventLoopGroup? = null

    @Volatile
    private var workerGroup: EventLoopGroup? = null

    @Volatile
    private var serverChannel: Channel? = null

    @Volatile
    override var boundPort: Int = 0
        private set

    override val name: String
        get() = config.name

    override val activeConnectionCount: Int
        get() = activeChannels.size

    init {
        metrics.bindTcpServerGauges(
            serverName = config.name,
            isRunningSupplier = { isRunning },
            activeConnectionsSupplier = { activeConnectionCount },
        )
    }

    override fun activeChannelIds(): Set<String> = activeChannels.keys.toSet()

    override suspend fun start() {
        if (!_state.compareAndSet(TcpServerState.STOPPED, TcpServerState.STARTING)) {
            return
        }

        val (boss, worker, bootstrap) = createBootstrap()
        try {
            val bindFuture = bootstrap.bind(config.host, config.port)
            bindFuture.awaitChannelFuture()
            val channel = bindFuture.channel()
            serverChannel = channel
            boundPort = (channel.localAddress() as InetSocketAddress).port
            _state.value = TcpServerState.RUNNING
            logger.info(
                "[{}] Persistent TCP server started on {}:{} (readerIdleTimeout={}).",
                config.name,
                config.host,
                boundPort,
                config.readerIdleTimeout,
            )
        } catch (ex: Throwable) {
            cleanupGroupsAsync(boss, worker)
            _state.value = TcpServerState.STOPPED
            throw ex
        }
    }

    override fun startSync() {
        if (!_state.compareAndSet(TcpServerState.STOPPED, TcpServerState.STARTING)) {
            return
        }

        val (boss, worker, bootstrap) = createBootstrap()
        try {
            val channel = bootstrap.bind(config.host, config.port).syncUninterruptibly().channel()
            serverChannel = channel
            boundPort = (channel.localAddress() as InetSocketAddress).port
            _state.value = TcpServerState.RUNNING
            logger.info(
                "[{}] Persistent TCP server started synchronously on {}:{} (readerIdleTimeout={}).",
                config.name,
                config.host,
                boundPort,
                config.readerIdleTimeout,
            )
        } catch (ex: Throwable) {
            worker.shutdownGracefully(0, 2, TimeUnit.SECONDS)
            boss.shutdownGracefully(0, 2, TimeUnit.SECONDS)
            bossGroup = null
            workerGroup = null
            _state.value = TcpServerState.STOPPED
            throw ex
        }
    }

    override suspend fun send(channelId: String, payload: ByteArray) {
        send(channelId, payload, elapsedMs = null)
    }

    override suspend fun send(channelId: String, payload: ByteArray, elapsedMs: Long?) {
        if (_state.value != TcpServerState.RUNNING) {
            throw FepConnectionClosedException("FEP TCP server '${config.name}' is not running (state=${_state.value}).")
        }

        val channel = activeChannels[channelId]?.takeIf { it.isActive }
            ?: throw FepNotConnectedException(
                "No active inbound channel found for channelId='$channelId' on server '${config.name}'.",
            )

        try {
            channel.writeAndFlush(payload).awaitChannelFuture()
            metrics.recordTcpServerFrame(config.name, "outbound", FepMetrics.OUTCOME_SUCCESS)
            publishTxLog(
                direction = FepTxLogDirection.INBOUND_RES,
                payload = payload,
                guid = extractGuidOrNull(payload),
                channelId = channelId,
                elapsedMs = elapsedMs,
            )
        } catch (ex: CancellationException) {
            throw ex
        } catch (ex: Throwable) {
            metrics.recordTcpServerFrame(config.name, "outbound", FepMetrics.OUTCOME_ERROR)
            throw FepConnectionClosedException(
                "Failed to write outbound response to channelId='$channelId' on server '${config.name}'.",
                ex,
            )
        }
    }

    override fun setInboundFrameListener(listener: ((InboundTcpFrame) -> Unit)?) {
        inboundFrameListener.set(listener)
    }

    override fun setChannelInactiveListener(listener: ((channelId: String) -> Unit)?) {
        channelInactiveListener.set(listener)
    }

    override suspend fun stop() {
        val prev = _state.value
        if (prev == TcpServerState.STOPPED || prev == TcpServerState.STOPPING) {
            return
        }
        if (!_state.compareAndSet(prev, TcpServerState.STOPPING)) {
            return
        }

        logger.info("[{}] Stopping persistent TCP server (activeConnections={})...", config.name, activeChannels.size)

        withContext(NonCancellable) {
            val channelsToClose = activeChannels.values.toList()
            activeChannels.clear()
            for (ch in channelsToClose) {
                if (ch.isOpen) {
                    runCatching { ch.close().awaitChannelFuture() }
                }
            }

            val srv = serverChannel
            serverChannel = null
            if (srv != null && srv.isOpen) {
                runCatching { srv.close().awaitChannelFuture() }
            }

            val boss = bossGroup
            val worker = workerGroup
            bossGroup = null
            workerGroup = null
            cleanupGroupsAsync(boss, worker)

            boundPort = 0
            _state.value = TcpServerState.STOPPED
            logger.info("[{}] Persistent TCP server stopped.", config.name)
        }
    }

    override fun close() {
        val prev = _state.value
        if (prev == TcpServerState.STOPPED || prev == TcpServerState.STOPPING) {
            return
        }
        if (!_state.compareAndSet(prev, TcpServerState.STOPPING)) {
            return
        }

        logger.info("[{}] Closing persistent TCP server synchronously...", config.name)
        val channelsToClose = activeChannels.values.toList()
        activeChannels.clear()
        channelsToClose.forEach { if (it.isOpen) it.close() }

        serverChannel?.close()
        serverChannel = null

        workerGroup?.shutdownGracefully(0, 2, TimeUnit.SECONDS)
        bossGroup?.shutdownGracefully(0, 2, TimeUnit.SECONDS)
        workerGroup = null
        bossGroup = null
        boundPort = 0
        _state.value = TcpServerState.STOPPED
    }

    private fun createBootstrap(): Triple<EventLoopGroup, EventLoopGroup, ServerBootstrap> {
        val boss = MultiThreadIoEventLoopGroup(config.bossThreads, NioIoHandler.newFactory())
        val worker = MultiThreadIoEventLoopGroup(config.workerThreads, NioIoHandler.newFactory())
        bossGroup = boss
        workerGroup = worker

        val bootstrap = ServerBootstrap()
            .group(boss, worker)
            .channel(NioServerSocketChannel::class.java)
            .option(ChannelOption.SO_BACKLOG, config.backlog)
            .option(ChannelOption.SO_REUSEADDR, true)
            .childOption(ChannelOption.TCP_NODELAY, config.tcpNoDelay)
            .childOption(ChannelOption.SO_KEEPALIVE, config.keepAlive)
            .childHandler(object : ChannelInitializer<SocketChannel>() {
                override fun initChannel(ch: SocketChannel) {
                    val pipeline = ch.pipeline()
                    if (config.readerIdleTimeout > Duration.ZERO) {
                        pipeline.addLast(
                            "idleStateHandler",
                            IdleStateHandler(
                                config.readerIdleTimeout.inWholeMilliseconds,
                                0L,
                                0L,
                                TimeUnit.MILLISECONDS,
                            ),
                        )
                    }
                    pipeline.addLast("frameDecoder", framingStrategy.createDecoder())
                    pipeline.addLast("frameEncoder", framingStrategy.createEncoder())
                    pipeline.addLast("fepServerInboundHandler", FepServerInboundHandler())
                }
            })

        return Triple(boss, worker, bootstrap)
    }

    private suspend fun cleanupGroupsAsync(boss: EventLoopGroup?, worker: EventLoopGroup?) {
        if (worker != null) {
            runCatching { worker.shutdownGracefully(0, 2, TimeUnit.SECONDS).awaitNetty() }
                .onFailure { logger.warn("[{}] Error shutting down Netty worker group", config.name, it) }
        }
        if (boss != null) {
            runCatching { boss.shutdownGracefully(0, 2, TimeUnit.SECONDS).awaitNetty() }
                .onFailure { logger.warn("[{}] Error shutting down Netty boss group", config.name, it) }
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

    private inner class FepServerInboundHandler : SimpleChannelInboundHandler<ByteArray>() {

        override fun channelActive(ctx: ChannelHandlerContext) {
            val channelId = ctx.channel().id().asShortText()
            activeChannels[channelId] = ctx.channel()
            logger.info(
                "[{}] Accepted inbound TCP connection channelId={} from {} (activeConnections={}).",
                config.name,
                channelId,
                ctx.channel().remoteAddress(),
                activeChannels.size,
            )
            super.channelActive(ctx)
        }

        override fun channelRead0(ctx: ChannelHandlerContext, msg: ByteArray) {
            val channelId = ctx.channel().id().asShortText()

            val heartbeatAck = heartbeatProtocol.createHeartbeatAck(msg)
            if (heartbeatAck != null) {
                logger.debug("[{}] Received heartbeat request on channelId={}; sending ack.", config.name, channelId)
                ctx.writeAndFlush(heartbeatAck).addListener { future ->
                    if (future.isSuccess) {
                        metrics.recordTcpServerHeartbeatAck(config.name)
                        onHeartbeatAckSent?.invoke(channelId)
                    }
                }
                return
            }

            if (heartbeatProtocol.isHeartbeatResponse(msg)) {
                logger.debug("[{}] Received heartbeat response on channelId={}.", config.name, channelId)
                return
            }

            metrics.recordTcpServerFrame(config.name, "inbound", FepMetrics.OUTCOME_SUCCESS)
            publishTxLog(
                direction = FepTxLogDirection.INBOUND_REQ,
                payload = msg,
                guid = extractGuidOrNull(msg),
                channelId = channelId,
            )
            val listener = inboundFrameListener.get()
            if (listener != null) {
                listener(InboundTcpFrame(channelId = channelId, payload = msg))
            } else {
                logger.warn(
                    "[{}] Received {} byte inbound frame on channelId={} with no listener registered.",
                    config.name,
                    msg.size,
                    channelId,
                )
            }
        }

        override fun userEventTriggered(ctx: ChannelHandlerContext, evt: Any) {
            if (evt is IdleStateEvent && evt.state() == IdleState.READER_IDLE) {
                val channelId = ctx.channel().id().asShortText()
                logger.warn(
                    "[{}] Reader idle timeout ({}) exceeded for channelId={}; closing stale client connection.",
                    config.name,
                    config.readerIdleTimeout,
                    channelId,
                )
                metrics.recordTcpServerIdleEviction(config.name)
                onIdleClientEvicted?.invoke(channelId)
                ctx.close()
                return
            }
            super.userEventTriggered(ctx, evt)
        }

        override fun channelInactive(ctx: ChannelHandlerContext) {
            val channelId = ctx.channel().id().asShortText()
            activeChannels.remove(channelId, ctx.channel())
            logger.info(
                "[{}] Inbound TCP connection closed channelId={} (activeConnections={}).",
                config.name,
                channelId,
                activeChannels.size,
            )
            channelInactiveListener.get()?.invoke(channelId)
            super.channelInactive(ctx)
        }

        @Deprecated("Deprecated in ChannelInboundHandlerAdapter")
        override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
            val channelId = ctx.channel().id().asShortText()
            logger.error(
                "[{}] Unhandled pipeline exception on inbound channelId={}; closing channel.",
                config.name,
                channelId,
                cause,
            )
            ctx.close()
        }
    }
}
