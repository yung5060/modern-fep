package com.modern.fep.tcp.client

import com.modern.fep.tcp.exception.FepConnectionClosedException
import com.modern.fep.tcp.exception.FepDuplicateCorrelationIdException
import com.modern.fep.tcp.exception.FepNotConnectedException
import com.modern.fep.tcp.exception.FepRequestTimeoutException
import com.modern.fep.tcp.protocol.AsciiLengthFieldFramingStrategy
import com.modern.fep.tcp.protocol.FixedOffsetCorrelationIdExtractor
import io.netty.buffer.Unpooled
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.supervisorScope
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

class NettyPersistentTcpClientIntegrationTest {

    @Test
    fun `단일 연결 유지 소켓에서 다수 코루틴이 동시에 역순 응답을 멀티플렉싱으로 정확히 수신한다`() = runBlocking {
        val server = MockExternalInstitutionServer(
            onMessage = { ctx, msg ->
                val text = String(msg, StandardCharsets.US_ASCII)
                val correlationId = text.substring(8, 40)
                val index = correlationId.substring(23).toInt()
                // 앞선 요청일수록 더 늦게 응답하도록 의도적 역순 지연 부여
                val delayMs = ((50 - index) * 4L).coerceAtLeast(5L)
                val response = framedMsg(correlationId, "OK:$index")
                ctx.executor().schedule({
                    if (ctx.channel().isActive) {
                        ctx.writeAndFlush(response)
                    }
                }, delayMs, TimeUnit.MILLISECONDS)
            },
        )
        val port = server.start()

        val client = NettyPersistentTcpClient(
            config = FepTcpClientConfig(
                name = "multiplex-test",
                port = port,
                requestTimeout = 5.seconds,
                heartbeat = HeartbeatConfig(enabled = false),
            ),
        )

        try {
            client.start()
            client.awaitConnected(3.seconds)

            val results = (1..50).map { idx ->
                async {
                    val correlationId = guid32("MX", idx)
                    val request = framedMsg(correlationId, "REQ:$idx")
                    val response = client.send(request)
                    idx to String(response, StandardCharsets.US_ASCII)
                }
            }.awaitAll()

            results.forEach { (idx, responseText) ->
                val expectedId = guid32("MX", idx)
                assertEquals(String(framedMsg(expectedId, "OK:$idx"), StandardCharsets.US_ASCII), responseText)
            }

            // 단일 상시 연결 유지 및 메모리 누수 없음 확인
            assertEquals(1, server.connectionCount.get())
            assertEquals(0, client.pendingRequestCount)
        } finally {
            client.stop()
            server.close()
        }
    }

    @Test
    fun `실제 TCP 소켓에서 패킷 분할(Half-Packet) 및 병합(Sticky-Packet) 응답을 정상 디코딩한다`() = runBlocking {
        val framing = AsciiLengthFieldFramingStrategy(
            lengthFieldLength = 4,
            lengthIncludesHeader = true,
            stripLengthHeader = true,
        )
        val server = MockExternalInstitutionServer(
            framingStrategy = framing,
            onMessage = { ctx, msg ->
                val text = String(msg, StandardCharsets.US_ASCII)
                val correlationId = text.substring(0, 12)
                val body = "${correlationId}SPLIT_OK"
                val totalLength = (body.length + 4).toString().padStart(4, '0')
                val rawFrame = (totalLength + body).toByteArray(StandardCharsets.US_ASCII)

                // 프레임 인코더를 우회해 2바이트씩 쪼개어 분할 송신 (Half-Packet 시뮬레이션)
                val chunks = rawFrame.toList().chunked(2).map { it.toByteArray() }
                chunks.forEachIndexed { idx, chunk ->
                    ctx.executor().schedule({
                        if (ctx.channel().isActive) {
                            ctx.channel().pipeline().context("frameEncoder")
                                .writeAndFlush(Unpooled.wrappedBuffer(chunk))
                        }
                    }, (idx * 5L), TimeUnit.MILLISECONDS)
                }
            },
        )
        val port = server.start()

        val client = NettyPersistentTcpClient(
            config = FepTcpClientConfig(
                name = "fragmentation-test",
                port = port,
                requestTimeout = 5.seconds,
                heartbeat = HeartbeatConfig(enabled = false),
            ),
            framingStrategy = framing,
            correlationIdExtractor = FixedOffsetCorrelationIdExtractor(offset = 0, length = 12),
        )

        try {
            client.start()
            client.awaitConnected(3.seconds)

            val response = client.send("TX0000000101HELLO".toByteArray(StandardCharsets.US_ASCII))
            assertEquals("TX0000000101SPLIT_OK", String(response, StandardCharsets.US_ASCII))
            assertEquals(0, client.pendingRequestCount)
        } finally {
            client.stop()
            server.close()
        }
    }

    @Test
    fun `요청 타임아웃 발생 시 FepRequestTimeoutException이 발생하고 대기 레지스트리가 정리된다`() = runBlocking {
        val server = MockExternalInstitutionServer(
            onMessage = { ctx, msg ->
                val text = String(msg, StandardCharsets.US_ASCII)
                // SLOW 요청은 응답하지 않음(타임아웃 유도), FAST 요청은 즉시 에코
                if (text.contains("FAST")) {
                    ctx.writeAndFlush(msg)
                }
            },
        )
        val port = server.start()

        val client = NettyPersistentTcpClient(
            config = FepTcpClientConfig(
                name = "timeout-test",
                port = port,
                requestTimeout = 3.seconds,
                heartbeat = HeartbeatConfig(enabled = false),
            ),
        )

        try {
            client.start()
            client.awaitConnected(3.seconds)

            val slowGuid = guid32("TO", 201)
            val ex = assertThrows<FepRequestTimeoutException> {
                client.send(
                    payload = framedMsg(slowGuid, "SLOW"),
                    timeout = 200.milliseconds,
                )
            }
            assertEquals(slowGuid, ex.correlationId)
            assertEquals(0, client.pendingRequestCount)

            // 타임아웃 이후에도 기존 연결 유지 소켓은 정상 동작해야 함
            val fastGuid = guid32("TO", 202)
            val fastPayload = framedMsg(fastGuid, "FAST")
            val fastResponse = client.send(fastPayload)
            assertEquals(String(fastPayload, StandardCharsets.US_ASCII), String(fastResponse, StandardCharsets.US_ASCII))
        } finally {
            client.stop()
            server.close()
        }
    }

    @Test
    fun `연결 단절 시 대기 중 요청은 즉시 Fail-Fast 되고 서버 복구 시 자동 재연결된다`() = runBlocking {
        val server = MockExternalInstitutionServer(
            onMessage = { ctx, msg ->
                val text = String(msg, StandardCharsets.US_ASCII)
                if (text.contains("HOLD")) {
                    // 응답을 보류해 인플라이트 상태 유지
                } else {
                    ctx.writeAndFlush(msg)
                }
            },
        )
        val port = server.start()

        val client = NettyPersistentTcpClient(
            config = FepTcpClientConfig(
                name = "reconnect-test",
                port = port,
                requestTimeout = 10.seconds,
                reconnect = ReconnectConfig(
                    enabled = true,
                    initialDelay = 100.milliseconds,
                    maxDelay = 300.milliseconds,
                    multiplier = 1.5,
                    jitterFactor = 0.0,
                ),
                heartbeat = HeartbeatConfig(enabled = false),
            ),
        )

        try {
            client.start()
            client.awaitConnected(3.seconds)

            // 응답이 오지 않는 인플라이트 요청 2건 송신
            supervisorScope {
                val inFlight1 = async {
                    client.send(framedMsg(guid32("RC", 301), "HOLD"))
                }
                val inFlight2 = async {
                    client.send(framedMsg(guid32("RC", 302), "HOLD"))
                }

                // 두 요청이 레지스트리에 등록될 때까지 대기
                waitUntil(timeoutMs = 2000) { client.pendingRequestCount == 2 }

                // 서버 강제 종료 -> 10초 타임아웃을 기다리지 않고 즉시 FepConnectionClosedException 발생 확인
                val startedAt = System.nanoTime()
                server.stop()

                assertThrows<FepConnectionClosedException> { inFlight1.await() }
                assertThrows<FepConnectionClosedException> { inFlight2.await() }
                val elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt)
                assertTrue(elapsedMs < 2000, "Expected fail-fast under 2000ms, took ${elapsedMs}ms")
                assertEquals(0, client.pendingRequestCount)
            }

            // 동일 포트로 서버 재기동 -> 자동 재연결 및 정상 통신 복구 검증
            server.start(port)
            client.awaitConnected(5.seconds)

            val recPayload = framedMsg(guid32("RC", 303), "RECOVERED")
            val recovered = client.send(recPayload)
            assertEquals(String(recPayload, StandardCharsets.US_ASCII), String(recovered, StandardCharsets.US_ASCII))
            assertTrue(server.connectionCount.get() >= 2)
        } finally {
            client.stop()
            server.close()
        }
    }

    @Test
    fun `Writer Idle 시 Heartbeat를 자동 송수신하고, Reader Idle 초과(좀비 연결) 시 자동 재연결한다`() = runBlocking {
        val server = MockExternalInstitutionServer(respondToHeartbeat = true)
        val port = server.start()

        val sentHeartbeats = AtomicInteger(0)
        val receivedHeartbeats = AtomicInteger(0)

        val client = NettyPersistentTcpClient(
            config = FepTcpClientConfig(
                name = "heartbeat-test",
                port = port,
                requestTimeout = 3.seconds,
                reconnect = ReconnectConfig(
                    enabled = true,
                    initialDelay = 100.milliseconds,
                    maxDelay = 300.milliseconds,
                    jitterFactor = 0.0,
                ),
                heartbeat = HeartbeatConfig(
                    enabled = true,
                    writerIdleTimeout = 150.milliseconds,
                    readerIdleTimeout = 450.milliseconds,
                ),
            ),
            onHeartbeatSent = { sentHeartbeats.incrementAndGet() },
            onHeartbeatReceived = { receivedHeartbeats.incrementAndGet() },
        )

        try {
            client.start()
            client.awaitConnected(3.seconds)

            // 정상 Heartbeat(PING -> PONG) 왕복 확인
            waitUntil(timeoutMs = 2000) {
                sentHeartbeats.get() >= 2 && receivedHeartbeats.get() >= 2
            }
            assertEquals(1, server.connectionCount.get(), "Healthy heartbeat should keep single connection")

            // 서버가 PONG 응답을 멈춘 좀비 상태 시뮬레이션 -> readerIdleTimeout 초과로 절단 후 자동 재연결
            server.respondToHeartbeat = false
            waitUntil(timeoutMs = 3000) { server.connectionCount.get() >= 2 }

            // 서버 정상화 후 통신 재개 확인
            server.respondToHeartbeat = true
            client.awaitConnected(3.seconds)
            val afterZombiePayload = framedMsg(guid32("HB", 401), "AFTER_ZOMBIE")
            val response = client.send(afterZombiePayload)
            assertEquals(String(afterZombiePayload, StandardCharsets.US_ASCII), String(response, StandardCharsets.US_ASCII))
        } finally {
            client.stop()
            server.close()
        }
    }

    @Test
    fun `미연결 상태 요청 및 중복 거래고유번호 요청을 즉시 거부한다`() = runBlocking {
        val server = MockExternalInstitutionServer(
            onMessage = { _, _ -> /* hold response */ },
        )
        val port = server.start()

        val client = NettyPersistentTcpClient(
            config = FepTcpClientConfig(
                name = "guard-test",
                port = port,
                requestTimeout = 2.seconds,
                heartbeat = HeartbeatConfig(enabled = false),
            ),
        )

        try {
            // start() 이전 미연결 상태에서는 즉시 FepNotConnectedException
            assertThrows<FepNotConnectedException> {
                client.send(framedMsg(guid32("GD", 501), "NOT_READY"))
            }

            client.start()
            client.awaitConnected(3.seconds)

            val dupPayload = framedMsg(guid32("GD", 502), "DUP")
            supervisorScope {
                val first = async {
                    client.send(
                        payload = dupPayload,
                        timeout = 500.milliseconds,
                    )
                }
                waitUntil(timeoutMs = 1000) { client.pendingRequestCount == 1 }

                assertThrows<FepDuplicateCorrelationIdException> {
                    client.send(dupPayload)
                }

                assertThrows<FepRequestTimeoutException> { first.await() }
                assertEquals(0, client.pendingRequestCount)
            }
        } finally {
            client.stop()
            server.close()
        }
    }

    private fun guid32(tag: String, seq: Int): String =
        "20270102160000000OB${tag.padEnd(4, '0').substring(0, 4)}${seq.toString().padStart(9, '0')}"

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
