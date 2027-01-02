package com.modern.fep.tcp.server

import com.modern.fep.tcp.client.FepTcpClientConfig
import com.modern.fep.tcp.client.HeartbeatConfig
import com.modern.fep.tcp.client.NettyPersistentTcpClient
import com.modern.fep.tcp.client.ReconnectConfig
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

class NettyPersistentTcpServerIntegrationTest {

    @Test
    fun `다중 VAN 클라이언트가 동시 상시 접속해 요청을 보내면 각 원 소켓 채널로 정확히 회신된다`() = runBlocking {
        val serverScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val server = NettyPersistentTcpServer(
            config = FepTcpServerConfig(
                name = "multi-van-server",
                host = "127.0.0.1",
                port = 0,
                readerIdleTimeout = Duration.ZERO,
            ),
        )

        server.setInboundFrameListener { frame ->
            serverScope.launch {
                val reqText = String(frame.payload, StandardCharsets.US_ASCII)
                val txId = reqText.substring(8, 40)
                val body = reqText.substring(40)
                val reply = framedMsg(txId, "SRV_OK($body)@${frame.channelId}")
                server.send(frame.channelId, reply)
            }
        }

        server.start()
        val vanA = NettyPersistentTcpClient(
            config = FepTcpClientConfig(
                name = "mock-van-a",
                port = server.boundPort,
                heartbeat = HeartbeatConfig(enabled = false),
            ),
        )
        val vanB = NettyPersistentTcpClient(
            config = FepTcpClientConfig(
                name = "mock-van-b",
                port = server.boundPort,
                heartbeat = HeartbeatConfig(enabled = false),
            ),
        )

        try {
            vanA.start()
            vanB.start()
            vanA.awaitConnected(3.seconds)
            vanB.awaitConnected(3.seconds)
            waitUntil(timeoutMs = 2000) { server.activeConnectionCount == 2 }

            val resultsA = (1..10).map { idx ->
                async {
                    val txId = guid32("VA", idx)
                    val res = vanA.send(framedMsg(txId, "A_$idx"))
                    txId to String(res, StandardCharsets.US_ASCII)
                }
            }
            val resultsB = (1..10).map { idx ->
                async {
                    val txId = guid32("VB", idx)
                    val res = vanB.send(framedMsg(txId, "B_$idx"))
                    txId to String(res, StandardCharsets.US_ASCII)
                }
            }

            val resolvedA = resultsA.awaitAll()
            val resolvedB = resultsB.awaitAll()

            val channelIdsA = resolvedA.map { (txId, text) ->
                assertTrue(text.substring(8).startsWith("${txId}SRV_OK(A_"), "Unexpected VAN-A response: $text")
                text.substringAfter("@")
            }.toSet()
            val channelIdsB = resolvedB.map { (txId, text) ->
                assertTrue(text.substring(8).startsWith("${txId}SRV_OK(B_"), "Unexpected VAN-B response: $text")
                text.substringAfter("@")
            }.toSet()

            assertEquals(1, channelIdsA.size)
            assertEquals(1, channelIdsB.size)
            assertTrue(channelIdsA.first() != channelIdsB.first(), "VAN-A and VAN-B must use distinct channels")
        } finally {
            vanA.stop()
            vanB.stop()
            server.stop()
            serverScope.cancel()
        }
    }

    @Test
    fun `VAN Heartbeat PING 요청에 자동 PONG 응답하며 좀비 클라이언트는 Reader Idle 초과 시 정리한다`() = runBlocking {
        val ackCount = AtomicInteger(0)
        val evictedCount = AtomicInteger(0)
        val businessFrameCount = AtomicInteger(0)

        val server = NettyPersistentTcpServer(
            config = FepTcpServerConfig(
                name = "heartbeat-idle-server",
                host = "127.0.0.1",
                port = 0,
                readerIdleTimeout = 400.milliseconds,
            ),
            onHeartbeatAckSent = { ackCount.incrementAndGet() },
            onIdleClientEvicted = { evictedCount.incrementAndGet() },
        )
        server.setInboundFrameListener { businessFrameCount.incrementAndGet() }
        server.start()

        val healthyVan = NettyPersistentTcpClient(
            config = FepTcpClientConfig(
                name = "healthy-van",
                port = server.boundPort,
                heartbeat = HeartbeatConfig(
                    enabled = true,
                    writerIdleTimeout = 120.milliseconds,
                    readerIdleTimeout = 600.milliseconds,
                ),
            ),
        )
        val silentZombieVan = NettyPersistentTcpClient(
            config = FepTcpClientConfig(
                name = "zombie-van",
                port = server.boundPort,
                reconnect = ReconnectConfig(enabled = false),
                heartbeat = HeartbeatConfig(enabled = false),
            ),
        )

        try {
            healthyVan.start()
            silentZombieVan.start()
            healthyVan.awaitConnected(3.seconds)
            silentZombieVan.awaitConnected(3.seconds)
            waitUntil(timeoutMs = 2000) { server.activeConnectionCount == 2 }

            // 정상 VAN은 PING/PONG으로 생존, 침묵 VAN은 400ms 초과로 서버에서 자동 퇴출
            waitUntil(timeoutMs = 3000) {
                ackCount.get() >= 2 && evictedCount.get() >= 1 && server.activeConnectionCount == 1
            }

            assertTrue(healthyVan.isConnected, "Healthy VAN should stay connected via heartbeat")
            assertEquals(0, businessFrameCount.get(), "Heartbeat PING must not be forwarded as business frames")
        } finally {
            healthyVan.stop()
            silentZombieVan.stop()
            server.stop()
        }
    }

    private fun guid32(tag: String, seq: Int): String =
        "20270102160000000VN${tag.padEnd(4, '0').substring(0, 4)}${seq.toString().padStart(9, '0')}"

    private fun framedMsg(guid32: String, body: String): ByteArray {
        val raw = guid32 + body
        val total = (8 + raw.length).toString().padStart(8, '0')
        return (total + raw).toByteArray(StandardCharsets.US_ASCII)
    }

    private suspend fun waitUntil(timeoutMs: Long, predicate: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
        while (!predicate()) {
            if (System.nanoTime() > deadline) {
                throw AssertionError("Condition was not met within ${timeoutMs}ms")
            }
            delay(20.milliseconds)
        }
    }
}
