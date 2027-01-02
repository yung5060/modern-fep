package com.modern.fep.mock.server

import com.modern.fep.mock.codec.FixedLengthEucKrTelegram
import com.modern.fep.mock.codec.MockAsciiLengthFrameDecoder
import com.modern.fep.mock.codec.MockAsciiLengthFrameEncoder
import com.modern.fep.mock.config.MockInstitutionProperties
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
import org.slf4j.LoggerFactory
import org.springframework.context.SmartLifecycle
import org.springframework.stereotype.Component
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

data class MockServerStatus(
    val enabled: Boolean,
    val running: Boolean,
    val host: String,
    val boundPort: Int,
    val activeConnections: Int,
    val defaultDelayMs: Long,
    val respondToHeartbeat: Boolean,
    val receivedRequests: Long,
    val sentResponses: Long,
    val receivedHeartbeats: Long,
    val droppedRequests: Long,
    val forcedDisconnects: Long,
)

/**
 * `modern-fep`의 당발(Outbound) TCP Client 접속을 수용하는 Mock 대외기관 TCP Server.
 *
 * 전문 본문(거래고유번호 12바이트 이후)에 따른 시뮬레이션 규칙:
 * - `PING` (전문 전체) : Heartbeat (`respondToHeartbeat=true` 시 `PONG` 자동 응답)
 * - `DELAY:<ms>:<내용>` : 지정된 ms만큼 비동기 지연 후 `<txId>RES:<내용>` 응답
 * - `DROP...` : 의도적 무응답 (타임아웃 시뮬레이션)
 * - `DISCONNECT...` : 즉시 소켓 강제 종료 (Fail-Fast 및 자동 재연결 시뮬레이션)
 * - 그 외 일반 전문 : `defaultDelayMs` 후 `<txId>RES:<본문>` 응답
 */
@Component
class MockExternalTcpServer(
    private val properties: MockInstitutionProperties,
) : SmartLifecycle {

    private val logger = LoggerFactory.getLogger(MockExternalTcpServer::class.java)

    private val running = AtomicBoolean(false)
    private val activeChannels = ConcurrentHashMap<String, Channel>()

    private val defaultDelayMs = AtomicLong(properties.server.defaultDelayMs)
    private val respondToHeartbeat = AtomicBoolean(properties.server.respondToHeartbeat)

    private val receivedRequests = AtomicLong(0)
    private val sentResponses = AtomicLong(0)
    private val receivedHeartbeats = AtomicLong(0)
    private val droppedRequests = AtomicLong(0)
    private val forcedDisconnects = AtomicLong(0)

    @Volatile
    private var bossGroup: EventLoopGroup? = null

    @Volatile
    private var workerGroup: EventLoopGroup? = null

    @Volatile
    private var serverChannel: Channel? = null

    private val _boundPort = AtomicInteger(0)

    val boundPort: Int
        get() = _boundPort.get()

    override fun start() {
        val cfg = properties.server
        if (!cfg.enabled) {
            logger.info("MockExternalTcpServer is disabled by configuration.")
            return
        }
        if (!running.compareAndSet(false, true)) return

        val boss = MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory())
        val worker = MultiThreadIoEventLoopGroup(2, NioIoHandler.newFactory())
        bossGroup = boss
        workerGroup = worker

        val bootstrap = ServerBootstrap()
            .group(boss, worker)
            .channel(NioServerSocketChannel::class.java)
            .option(ChannelOption.SO_BACKLOG, 512)
            .option(ChannelOption.SO_REUSEADDR, true)
            .childOption(ChannelOption.TCP_NODELAY, true)
            .childOption(ChannelOption.SO_KEEPALIVE, true)
            .childHandler(object : ChannelInitializer<SocketChannel>() {
                override fun initChannel(ch: SocketChannel) {
                    val pipeline = ch.pipeline()
                    val idleMs = cfg.readerIdleTimeout.toMillis()
                    if (idleMs > 0) {
                        pipeline.addLast(
                            "idleStateHandler",
                            IdleStateHandler(idleMs, 0L, 0L, TimeUnit.MILLISECONDS),
                        )
                    }
                    pipeline.addLast(
                        "frameDecoder",
                        MockAsciiLengthFrameDecoder(
                            lengthFieldLength = cfg.lengthFieldLength,
                            lengthIncludesHeader = cfg.lengthIncludesHeader,
                            stripLengthHeader = cfg.stripLengthHeader,
                        ),
                    )
                    pipeline.addLast(
                        "frameEncoder",
                        MockAsciiLengthFrameEncoder(
                            lengthFieldLength = cfg.lengthFieldLength,
                            lengthIncludesHeader = cfg.lengthIncludesHeader,
                            stripLengthHeader = cfg.stripLengthHeader,
                        ),
                    )
                    pipeline.addLast("mockExternalHandler", MockExternalInboundHandler())
                }
            })

        val channel = bootstrap.bind(cfg.host, cfg.port).syncUninterruptibly().channel()
        serverChannel = channel
        _boundPort.set((channel.localAddress() as InetSocketAddress).port)
        logger.info(
            "MockExternalTcpServer listening on {}:{} (defaultDelayMs={}, respondToHeartbeat={}).",
            cfg.host,
            boundPort,
            defaultDelayMs.get(),
            respondToHeartbeat.get(),
        )
    }

    override fun stop() {
        if (!running.compareAndSet(true, false)) return
        logger.info("Stopping MockExternalTcpServer...")

        activeChannels.values.toList().forEach { if (it.isOpen) it.close() }
        activeChannels.clear()
        serverChannel?.close()
        serverChannel = null
        workerGroup?.shutdownGracefully(0, 2, TimeUnit.SECONDS)
        bossGroup?.shutdownGracefully(0, 2, TimeUnit.SECONDS)
        workerGroup = null
        bossGroup = null
        _boundPort.set(0)
    }

    override fun isRunning(): Boolean = running.get()

    fun disconnectAll(): Int {
        val channels = activeChannels.values.toList()
        channels.forEach { if (it.isOpen) it.close() }
        if (channels.isNotEmpty()) {
            forcedDisconnects.addAndGet(channels.size.toLong())
            logger.warn("Manually disconnected {} active FEP client connection(s).", channels.size)
        }
        return channels.size
    }

    fun updateConfig(newDelayMs: Long? = null, newRespondToHeartbeat: Boolean? = null): MockServerStatus {
        if (newDelayMs != null) {
            require(newDelayMs >= 0L) { "defaultDelayMs must be >= 0" }
            defaultDelayMs.set(newDelayMs)
        }
        if (newRespondToHeartbeat != null) {
            respondToHeartbeat.set(newRespondToHeartbeat)
        }
        logger.info(
            "Updated MockExternalTcpServer config: defaultDelayMs={}, respondToHeartbeat={}",
            defaultDelayMs.get(),
            respondToHeartbeat.get(),
        )
        return snapshot()
    }

    fun snapshot(): MockServerStatus = MockServerStatus(
        enabled = properties.server.enabled,
        running = running.get(),
        host = properties.server.host,
        boundPort = boundPort,
        activeConnections = activeChannels.size,
        defaultDelayMs = defaultDelayMs.get(),
        respondToHeartbeat = respondToHeartbeat.get(),
        receivedRequests = receivedRequests.get(),
        sentResponses = sentResponses.get(),
        receivedHeartbeats = receivedHeartbeats.get(),
        droppedRequests = droppedRequests.get(),
        forcedDisconnects = forcedDisconnects.get(),
    )

    private inner class MockExternalInboundHandler : SimpleChannelInboundHandler<ByteArray>() {

        override fun channelActive(ctx: ChannelHandlerContext) {
            val channelId = ctx.channel().id().asShortText()
            activeChannels[channelId] = ctx.channel()
            logger.info(
                "MockExternalTcpServer accepted connection channelId={} from {} (active={}).",
                channelId,
                ctx.channel().remoteAddress(),
                activeChannels.size,
            )
            super.channelActive(ctx)
        }

        override fun channelRead0(ctx: ChannelHandlerContext, msg: ByteArray) {
            val channelId = ctx.channel().id().asShortText()
            if (MockAsciiLengthFrameDecoder.matchesHeartbeatPayload(msg, PING_BYTES)) {
                receivedHeartbeats.incrementAndGet()
                if (respondToHeartbeat.get()) {
                    ctx.writeAndFlush(PONG_BYTES.copyOf())
                    logger.debug("Replied PONG to heartbeat on channelId={}.", channelId)
                } else {
                    logger.debug("Ignored PING (respondToHeartbeat=false) on channelId={}.", channelId)
                }
                return
            }

            receivedRequests.incrementAndGet()

            // 실무 표준 EUC-KR 고정길이 전문([48..52) == "REQ ")인 경우 바이트 원형 그대로 보존하여 응답한다.
            if (FixedLengthEucKrTelegram.isFixedLengthRequest(msg)) {
                val txId = FixedLengthEucKrTelegram.extractGuid(msg)
                val memo = FixedLengthEucKrTelegram.extractMemo(msg)
                logger.debug(
                    "MockExternalTcpServer received fixed EUC-KR telegram on channelId={} (txId='{}', bytes={}).",
                    channelId,
                    txId,
                    msg.size,
                )
                when {
                    memo.startsWith("DROP") -> {
                        droppedRequests.incrementAndGet()
                        logger.info("Simulating DROP for fixed txId='{}' on channelId={}.", txId, channelId)
                    }

                    memo.startsWith("DISCONNECT") -> {
                        forcedDisconnects.incrementAndGet()
                        logger.info("Simulating DISCONNECT for fixed txId='{}' on channelId={}.", txId, channelId)
                        ctx.close()
                    }

                    memo.startsWith("DELAY:") -> {
                        val parts = memo.split(":", limit = 3)
                        val delayMs = parts.getOrNull(1)?.toLongOrNull()?.coerceAtLeast(0L) ?: defaultDelayMs.get()
                        val innerMemo = parts.getOrNull(2) ?: ""
                        val replyBytes = FixedLengthEucKrTelegram.buildResponse(
                            requestPayload = msg,
                            responseCode = FixedLengthEucKrTelegram.CODE_SUCCESS,
                            memoOverride = innerMemo,
                        )
                        scheduleReply(ctx, replyBytes, delayMs)
                    }

                    else -> {
                        val replyBytes = FixedLengthEucKrTelegram.buildResponse(
                            requestPayload = msg,
                            responseCode = FixedLengthEucKrTelegram.CODE_SUCCESS,
                        )
                        scheduleReply(ctx, replyBytes, defaultDelayMs.get())
                    }
                }
                return
            }

            val text = String(msg, StandardCharsets.UTF_8)
            val hasLenPrefix = !properties.server.stripLengthHeader &&
                msg.size >= FixedLengthEucKrTelegram.GUID_OFFSET + FixedLengthEucKrTelegram.GUID_LENGTH &&
                MockAsciiLengthFrameDecoder.hasEmbeddedLengthHeader(
                    msg,
                    properties.server.lengthFieldLength,
                    properties.server.lengthIncludesHeader,
                )
            val guidStart = if (hasLenPrefix) FixedLengthEucKrTelegram.GUID_OFFSET else 0
            val guidEnd = guidStart + FixedLengthEucKrTelegram.GUID_LENGTH
            val txId = if (text.length >= guidEnd) text.substring(guidStart, guidEnd) else ""
            val body = if (text.length >= guidEnd) text.substring(guidEnd) else text

            logger.debug("MockExternalTcpServer received on channelId={}: '{}'", channelId, text)

            when {
                body.startsWith("DROP") -> {
                    droppedRequests.incrementAndGet()
                    logger.info("Simulating DROP (no response) for txId='{}' on channelId={}.", txId, channelId)
                }

                body.startsWith("DISCONNECT") -> {
                    forcedDisconnects.incrementAndGet()
                    logger.info("Simulating DISCONNECT for txId='{}' on channelId={}.", txId, channelId)
                    ctx.close()
                }

                body.startsWith("DELAY:") -> {
                    val parts = body.split(":", limit = 3)
                    val delayMs = parts.getOrNull(1)?.toLongOrNull()?.coerceAtLeast(0L) ?: defaultDelayMs.get()
                    val innerBody = parts.getOrNull(2) ?: ""
                    val rawReply = "${txId}RES:$innerBody".toByteArray(StandardCharsets.UTF_8)
                    val replyBytes = if (hasLenPrefix) FixedLengthEucKrTelegram.wrapWithTotalLength(rawReply) else rawReply
                    scheduleReply(ctx, replyBytes, delayMs)
                }

                else -> {
                    val rawReply = "${txId}RES:$body".toByteArray(StandardCharsets.UTF_8)
                    val replyBytes = if (hasLenPrefix) FixedLengthEucKrTelegram.wrapWithTotalLength(rawReply) else rawReply
                    scheduleReply(ctx, replyBytes, defaultDelayMs.get())
                }
            }
        }

        private fun scheduleReply(ctx: ChannelHandlerContext, replyBytes: ByteArray, delayMs: Long) {
            if (delayMs <= 0L) {
                if (ctx.channel().isActive) {
                    ctx.writeAndFlush(replyBytes)
                    sentResponses.incrementAndGet()
                }
                return
            }

            ctx.executor().schedule({
                if (ctx.channel().isActive) {
                    ctx.writeAndFlush(replyBytes)
                    sentResponses.incrementAndGet()
                }
            }, delayMs, TimeUnit.MILLISECONDS)
        }

        override fun userEventTriggered(ctx: ChannelHandlerContext, evt: Any) {
            if (evt is IdleStateEvent && evt.state() == IdleState.READER_IDLE) {
                logger.warn("MockExternalTcpServer closing idle channelId={}.", ctx.channel().id().asShortText())
                ctx.close()
                return
            }
            super.userEventTriggered(ctx, evt)
        }

        override fun channelInactive(ctx: ChannelHandlerContext) {
            val channelId = ctx.channel().id().asShortText()
            activeChannels.remove(channelId, ctx.channel())
            logger.info("MockExternalTcpServer closed channelId={} (active={}).", channelId, activeChannels.size)
            super.channelInactive(ctx)
        }

        @Deprecated("Deprecated in ChannelInboundHandlerAdapter")
        override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
            logger.error("MockExternalTcpServer pipeline error on channelId={}.", ctx.channel().id().asShortText(), cause)
            ctx.close()
        }
    }

    companion object {
        private val PING_BYTES = "PING".toByteArray(StandardCharsets.US_ASCII)
        private val PONG_BYTES = "PONG".toByteArray(StandardCharsets.US_ASCII)
    }
}
