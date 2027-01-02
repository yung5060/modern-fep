package com.modern.fep.mock.van

import com.modern.fep.mock.codec.FixedLengthEucKrTelegram
import com.modern.fep.mock.codec.MockAsciiLengthFrameDecoder
import com.modern.fep.mock.codec.MockAsciiLengthFrameEncoder
import com.modern.fep.mock.config.MockInstitutionProperties
import io.netty.bootstrap.Bootstrap
import io.netty.channel.Channel
import io.netty.channel.ChannelFuture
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
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withTimeout
import org.slf4j.LoggerFactory
import org.springframework.context.SmartLifecycle
import org.springframework.stereotype.Component
import java.nio.charset.StandardCharsets
import java.security.SecureRandom
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

data class MockVanStatus(
    val enabled: Boolean,
    val connected: Boolean,
    val targetHost: String,
    val targetPort: Int,
    val pendingRequests: Int,
    val sentRequests: Long,
    val receivedResponses: Long,
)

data class VanSendResult(
    val txId: String,
    val request: String,
    val response: String,
    val elapsedMs: Long,
)

data class VanFixedSendResult(
    val txId: String,
    val requestBytes: Int,
    val responseBytes: Int,
    val decoded: FixedLengthEucKrTelegram.DecodedFixedTelegram?,
    val elapsedMs: Long,
)

class VanNotConnectedException(message: String) : RuntimeException(message)
class VanRequestTimeoutException(message: String) : RuntimeException(message)

/**
 * `modern-fep`의 타발(Inbound) TCP Server(기본 포트 9100)에 상시 연결하여
 * VAN 승인 요청을 송신·응답 확인할 수 있는 Mock VAN TCP Client.
 */
@Component
class MockVanTcpClient(
    private val properties: MockInstitutionProperties,
) : SmartLifecycle {

    private val logger = LoggerFactory.getLogger(MockVanTcpClient::class.java)

    private val running = AtomicBoolean(false)
    private val activeChannel = AtomicReference<Channel?>(null)
    private val pending = ConcurrentHashMap<String, CompletableDeferred<ByteArray>>()

    private val bootInstanceTag = generateBootTag()
    private val txSequence = AtomicLong(1)
    private val sentRequests = AtomicLong(0)
    private val receivedResponses = AtomicLong(0)

    @Volatile
    private var eventLoopGroup: EventLoopGroup? = null

    @Volatile
    private var clientScope: CoroutineScope? = null

    @Volatile
    private var supervisorJob: Job? = null

    override fun start() {
        val cfg = properties.vanClient
        if (!cfg.enabled) {
            logger.info("MockVanTcpClient is disabled by configuration.")
            return
        }
        if (!running.compareAndSet(false, true)) return

        val group = MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory())
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default + CoroutineName("mock-van-client"))
        eventLoopGroup = group
        clientScope = scope

        logger.info("MockVanTcpClient connecting persistently to {}:{}...", cfg.host, cfg.port)
        supervisorJob = scope.launch {
            runConnectLoop(group)
        }
    }

    override fun stop() {
        if (!running.compareAndSet(true, false)) return
        logger.info("Stopping MockVanTcpClient...")

        supervisorJob?.cancel()
        supervisorJob = null
        failAllPending(VanNotConnectedException("MockVanTcpClient is stopping"))
        activeChannel.getAndSet(null)?.close()
        clientScope?.cancel()
        clientScope = null
        eventLoopGroup?.shutdownGracefully(0, 2, TimeUnit.SECONDS)
        eventLoopGroup = null
    }

    override fun isRunning(): Boolean = running.get()

    val isConnected: Boolean
        get() = activeChannel.get()?.isActive == true

    suspend fun send(txId: String?, body: String, timeoutMs: Long? = null): VanSendResult {
        val channel = activeChannel.get()?.takeIf { it.isActive }
            ?: throw VanNotConnectedException(
                "MockVanTcpClient is not connected to ${properties.vanClient.host}:${properties.vanClient.port}",
            )

        val resolvedTxId = resolveTxId(txId)
        val rawBodyBytes = (resolvedTxId + body).toByteArray(StandardCharsets.UTF_8)
        val payload = if (!properties.vanClient.stripLengthHeader) {
            FixedLengthEucKrTelegram.wrapWithTotalLength(rawBodyBytes)
        } else {
            rawBodyBytes
        }
        val (responseBytes, elapsedMs) = sendRaw(channel, resolvedTxId, payload, timeoutMs)
        val responseBodyText = if (!properties.vanClient.stripLengthHeader &&
            responseBytes.size >= FixedLengthEucKrTelegram.TOTAL_LENGTH_FIELD_LENGTH
        ) {
            String(
                responseBytes,
                FixedLengthEucKrTelegram.TOTAL_LENGTH_FIELD_LENGTH,
                responseBytes.size - FixedLengthEucKrTelegram.TOTAL_LENGTH_FIELD_LENGTH,
                StandardCharsets.UTF_8,
            )
        } else {
            String(responseBytes, StandardCharsets.UTF_8)
        }
        return VanSendResult(
            txId = resolvedTxId,
            request = resolvedTxId + body,
            response = responseBodyText,
            elapsedMs = elapsedMs,
        )
    }

    suspend fun sendFixed(
        txId: String?,
        interfaceId: String,
        customerName: String,
        amount: Long,
        memo: String = "",
        timeoutMs: Long? = null,
    ): VanFixedSendResult {
        val channel = activeChannel.get()?.takeIf { it.isActive }
            ?: throw VanNotConnectedException(
                "MockVanTcpClient is not connected to ${properties.vanClient.host}:${properties.vanClient.port}",
            )

        val resolvedTxId = resolveTxId(txId)
        val payload = FixedLengthEucKrTelegram.encode(
            guid = resolvedTxId,
            interfaceId = interfaceId,
            responseCode = FixedLengthEucKrTelegram.CODE_REQUEST,
            customerName = customerName,
            amount = amount,
            memo = memo,
        )
        val (responseBytes, elapsedMs) = sendRaw(channel, resolvedTxId, payload, timeoutMs)
        return VanFixedSendResult(
            txId = resolvedTxId,
            requestBytes = payload.size,
            responseBytes = responseBytes.size,
            decoded = FixedLengthEucKrTelegram.decodeOrNull(responseBytes),
            elapsedMs = elapsedMs,
        )
    }

    private suspend fun sendRaw(
        channel: Channel,
        resolvedTxId: String,
        payload: ByteArray,
        timeoutMs: Long?,
    ): Pair<ByteArray, Long> {
        val effectiveTimeoutMs = timeoutMs ?: properties.vanClient.requestTimeout.toMillis()

        val deferred = CompletableDeferred<ByteArray>()
        if (pending.putIfAbsent(resolvedTxId, deferred) != null) {
            throw IllegalStateException("Duplicate in-flight txId: $resolvedTxId")
        }

        val startedAt = System.nanoTime()
        try {
            channel.writeAndFlush(payload).awaitVoid()
            sentRequests.incrementAndGet()

            val responseBytes = try {
                withTimeout(effectiveTimeoutMs) {
                    deferred.await()
                }
            } catch (ex: TimeoutCancellationException) {
                throw VanRequestTimeoutException("VAN request timed out after ${effectiveTimeoutMs}ms (txId=$resolvedTxId)")
            }

            val elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt)
            return responseBytes to elapsedMs
        } finally {
            pending.remove(resolvedTxId, deferred)
        }
    }

    fun snapshot(): MockVanStatus = MockVanStatus(
        enabled = properties.vanClient.enabled,
        connected = isConnected,
        targetHost = properties.vanClient.host,
        targetPort = properties.vanClient.port,
        pendingRequests = pending.size,
        sentRequests = sentRequests.get(),
        receivedResponses = receivedResponses.get(),
    )

    private fun resolveTxId(rawTxId: String?): String {
        val trimmed = rawTxId?.trim().orEmpty()
        if (trimmed.isEmpty()) {
            return FixedLengthEucKrTelegram.generateGuid("VN", bootInstanceTag, txSequence.getAndIncrement())
        }
        return if (trimmed.length >= FixedLengthEucKrTelegram.GUID_LENGTH) {
            trimmed.substring(0, FixedLengthEucKrTelegram.GUID_LENGTH)
        } else {
            trimmed.padEnd(FixedLengthEucKrTelegram.GUID_LENGTH, '0')
        }
    }

    private suspend fun runConnectLoop(group: EventLoopGroup) {
        val cfg = properties.vanClient
        while (running.get() && clientScope?.isActive == true) {
            val channel = tryConnect(group)
            if (channel != null) {
                try {
                    channel.closeFuture().awaitVoid()
                } catch (ex: CancellationException) {
                    if (channel.isOpen) channel.close()
                    throw ex
                } finally {
                    activeChannel.compareAndSet(channel, null)
                    failAllPending(VanNotConnectedException("MockVanTcpClient connection dropped"))
                }
            }

            if (!running.get()) break
            delay(cfg.reconnectDelay.toMillis())
        }
    }

    private suspend fun tryConnect(group: EventLoopGroup): Channel? {
        val cfg = properties.vanClient
        val bootstrap = Bootstrap()
            .group(group)
            .channel(NioSocketChannel::class.java)
            .option(ChannelOption.TCP_NODELAY, true)
            .option(ChannelOption.SO_KEEPALIVE, true)
            .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, cfg.connectTimeout.toMillis().toInt())
            .handler(object : ChannelInitializer<SocketChannel>() {
                override fun initChannel(ch: SocketChannel) {
                    val pipeline = ch.pipeline()
                    if (cfg.heartbeatEnabled) {
                        pipeline.addLast(
                            "idleStateHandler",
                            IdleStateHandler(
                                cfg.readerIdleTimeout.toMillis(),
                                cfg.writerIdleTimeout.toMillis(),
                                0L,
                                TimeUnit.MILLISECONDS,
                            ),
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
                    pipeline.addLast("mockVanInboundHandler", MockVanInboundHandler())
                }
            })

        return try {
            val future = bootstrap.connect(cfg.host, cfg.port)
            future.awaitVoid()
            future.channel()
        } catch (ex: CancellationException) {
            throw ex
        } catch (ex: Throwable) {
            logger.debug("MockVanTcpClient failed to connect to {}:{}: {}", cfg.host, cfg.port, ex.message)
            null
        }
    }

    private fun failAllPending(cause: Throwable) {
        for (key in pending.keys.toList()) {
            pending.remove(key)?.completeExceptionally(cause)
        }
    }

    private suspend fun ChannelFuture.awaitVoid(): Unit = suspendCancellableCoroutine { cont ->
        addListener { f ->
            val cf = f as ChannelFuture
            when {
                cf.isSuccess -> if (cont.isActive) cont.resume(Unit)
                cf.isCancelled -> if (cont.isActive) cont.cancel()
                else -> if (cont.isActive) cont.resumeWithException(cf.cause() ?: IllegalStateException("Channel op failed"))
            }
        }
    }

    private inner class MockVanInboundHandler : SimpleChannelInboundHandler<ByteArray>() {

        override fun channelActive(ctx: ChannelHandlerContext) {
            activeChannel.set(ctx.channel())
            logger.info(
                "MockVanTcpClient connected to {}:{} (channelId={}).",
                properties.vanClient.host,
                properties.vanClient.port,
                ctx.channel().id().asShortText(),
            )
            super.channelActive(ctx)
        }

        override fun channelRead0(ctx: ChannelHandlerContext, msg: ByteArray) {
            if (MockAsciiLengthFrameDecoder.matchesHeartbeatPayload(msg, PONG_BYTES)) {
                logger.debug("MockVanTcpClient received PONG.")
                return
            }
            if (MockAsciiLengthFrameDecoder.matchesHeartbeatPayload(msg, PING_BYTES)) {
                ctx.writeAndFlush(PONG_BYTES.copyOf())
                return
            }

            receivedResponses.incrementAndGet()
            val txId = if (!properties.vanClient.stripLengthHeader &&
                msg.size >= FixedLengthEucKrTelegram.GUID_OFFSET + FixedLengthEucKrTelegram.GUID_LENGTH
            ) {
                FixedLengthEucKrTelegram.extractGuid(msg)
            } else if (msg.size >= FixedLengthEucKrTelegram.GUID_LENGTH) {
                String(msg, 0, FixedLengthEucKrTelegram.GUID_LENGTH, StandardCharsets.US_ASCII).trim()
            } else {
                ""
            }
            if (txId.isNotEmpty()) {
                pending.remove(txId)?.complete(msg)
            }
        }

        override fun userEventTriggered(ctx: ChannelHandlerContext, evt: Any) {
            if (evt is IdleStateEvent) {
                when (evt.state()) {
                    IdleState.WRITER_IDLE -> ctx.writeAndFlush(PING_BYTES.copyOf())
                    IdleState.READER_IDLE -> ctx.close()
                    else -> Unit
                }
                return
            }
            super.userEventTriggered(ctx, evt)
        }

        override fun channelInactive(ctx: ChannelHandlerContext) {
            activeChannel.compareAndSet(ctx.channel(), null)
            failAllPending(VanNotConnectedException("MockVanTcpClient channel inactive"))
            super.channelInactive(ctx)
        }

        @Deprecated("Deprecated in ChannelInboundHandlerAdapter")
        override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
            logger.error("MockVanTcpClient pipeline error.", cause)
            ctx.close()
        }
    }

    companion object {
        private val PING_BYTES = "PING".toByteArray(StandardCharsets.US_ASCII)
        private val PONG_BYTES = "PONG".toByteArray(StandardCharsets.US_ASCII)
        private const val BASE36_CHARS = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
        private val RANDOM = SecureRandom()

        private fun generateBootTag(): String =
            buildString(4) {
                repeat(4) { append(BASE36_CHARS[RANDOM.nextInt(BASE36_CHARS.length)]) }
            }
    }
}
