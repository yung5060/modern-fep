package com.modern.fep.tcp.client

import com.modern.fep.tcp.protocol.AsciiLengthFieldFramingStrategy
import com.modern.fep.tcp.protocol.FixedPayloadHeartbeatProtocol
import com.modern.fep.tcp.protocol.FramingStrategy
import io.netty.bootstrap.ServerBootstrap
import io.netty.channel.Channel
import io.netty.channel.ChannelHandlerContext
import io.netty.channel.ChannelInitializer
import io.netty.channel.ChannelOption
import io.netty.channel.EventLoopGroup
import io.netty.channel.MultiThreadIoEventLoopGroup
import io.netty.channel.SimpleChannelInboundHandler
import io.netty.channel.group.DefaultChannelGroup
import io.netty.channel.nio.NioIoHandler
import io.netty.channel.socket.SocketChannel
import io.netty.channel.socket.nio.NioServerSocketChannel
import io.netty.util.concurrent.GlobalEventExecutor
import java.net.InetSocketAddress
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

/**
 * 통합 테스트용 Netty 4.2 기반 Mock 대외기관 TCP Server.
 *
 * 동일한 포트로 중지/재기동하여 단절 및 재연결 시나리오를 검증하거나,
 * 응답 지연·역순 응답·패킷 분할/병합·Heartbeat 무응답(좀비 연결) 등을 자유롭게 시뮬레이션한다.
 */
class MockExternalInstitutionServer(
    private val framingStrategy: FramingStrategy = AsciiLengthFieldFramingStrategy(),
    @Volatile var respondToHeartbeat: Boolean = true,
    @Volatile var onMessage: (ChannelHandlerContext, ByteArray) -> Unit = { ctx, msg ->
        ctx.writeAndFlush(msg)
    },
) : AutoCloseable {

    private var bossGroup: EventLoopGroup? = null
    private var workerGroup: EventLoopGroup? = null
    private var serverChannel: Channel? = null
    private val clientChannels = DefaultChannelGroup(GlobalEventExecutor.INSTANCE)
    private val running = AtomicBoolean(false)

    val connectionCount = AtomicInteger(0)
    val receivedHeartbeatCount = AtomicInteger(0)

    var boundPort: Int = 0
        private set

    fun start(port: Int = 0): Int {
        check(running.compareAndSet(false, true)) { "MockExternalInstitutionServer is already running" }

        val boss = MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory())
        val worker = MultiThreadIoEventLoopGroup(2, NioIoHandler.newFactory())
        bossGroup = boss
        workerGroup = worker

        val bootstrap = ServerBootstrap()
            .group(boss, worker)
            .channel(NioServerSocketChannel::class.java)
            .option(ChannelOption.SO_REUSEADDR, true)
            .childOption(ChannelOption.TCP_NODELAY, true)
            .childHandler(object : ChannelInitializer<SocketChannel>() {
                override fun initChannel(ch: SocketChannel) {
                    val pipeline = ch.pipeline()
                    pipeline.addLast("frameDecoder", framingStrategy.createDecoder())
                    pipeline.addLast("frameEncoder", framingStrategy.createEncoder())
                    pipeline.addLast("mockServerHandler", MockServerInboundHandler())
                }
            })

        val channel = bootstrap.bind("127.0.0.1", port).sync().channel()
        serverChannel = channel
        boundPort = (channel.localAddress() as InetSocketAddress).port
        return boundPort
    }

    /**
     * 현재 연결된 모든 클라이언트 소켓을 강제로 종료한다(서버 프로세스는 유지).
     */
    fun disconnectAllClients() {
        clientChannels.close().syncUninterruptibly()
    }

    /**
     * 서버 소켓과 모든 클라이언트 연결을 종료한다. 이후 동일 포트로 [start]를 다시 호출할 수 있다.
     */
    fun stop() {
        if (!running.compareAndSet(true, false)) return

        clientChannels.close().syncUninterruptibly()
        serverChannel?.close()?.syncUninterruptibly()
        serverChannel = null

        workerGroup?.shutdownGracefully(0, 2, TimeUnit.SECONDS)?.syncUninterruptibly()
        bossGroup?.shutdownGracefully(0, 2, TimeUnit.SECONDS)?.syncUninterruptibly()
        workerGroup = null
        bossGroup = null
    }

    override fun close() {
        stop()
    }

    private inner class MockServerInboundHandler : SimpleChannelInboundHandler<ByteArray>() {

        override fun channelActive(ctx: ChannelHandlerContext) {
            clientChannels.add(ctx.channel())
            connectionCount.incrementAndGet()
            super.channelActive(ctx)
        }

        override fun channelRead0(ctx: ChannelHandlerContext, msg: ByteArray) {
            if (FixedPayloadHeartbeatProtocol.matchesPayload(msg, FixedPayloadHeartbeatProtocol.DEFAULT_REQUEST_PAYLOAD)) {
                receivedHeartbeatCount.incrementAndGet()
                if (respondToHeartbeat) {
                    ctx.writeAndFlush(FixedPayloadHeartbeatProtocol.DEFAULT_RESPONSE_PAYLOAD.copyOf())
                }
                return
            }
            onMessage(ctx, msg)
        }
    }
}
