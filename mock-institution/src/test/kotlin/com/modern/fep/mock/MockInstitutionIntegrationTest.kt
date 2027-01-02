package com.modern.fep.mock

import com.modern.fep.mock.config.MockInstitutionProperties
import com.modern.fep.mock.server.MockExternalTcpServer
import com.modern.fep.mock.van.MockVanTcpClient
import com.modern.fep.mock.van.VanNotConnectedException
import com.modern.fep.mock.van.VanRequestTimeoutException
import com.modern.fep.mock.web.UpdateServerConfigRequest
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.ApplicationContext
import org.springframework.http.MediaType
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlin.time.Duration.Companion.milliseconds

@SpringBootTest
class MockInstitutionIntegrationTest {

    @Autowired
    private lateinit var applicationContext: ApplicationContext

    @Autowired
    private lateinit var externalTcpServer: MockExternalTcpServer

    @Test
    fun `Mock 대외기관 TCP Server 시뮬레이션(일반, DELAY, DROP, DISCONNECT)과 HTTP 제어 API가 정상 동작한다`() = runBlocking {
        val webClient = WebTestClient.bindToApplicationContext(applicationContext).build()

        // 1) GET /api/status 확인
        webClient.get()
            .uri("/api/status")
            .exchange()
            .expectStatus().isOk
            .expectBody()
            .jsonPath("$.server.running").isEqualTo(true)
            .jsonPath("$.server.boundPort").isEqualTo(externalTcpServer.boundPort)

        // 2) MockVanTcpClient로 MockExternalTcpServer에 실제 접속해 시뮬레이션 규약 검증
        val vanClient = MockVanTcpClient(
            MockInstitutionProperties(
                vanClient = MockInstitutionProperties.VanClientProperties(
                    enabled = true,
                    host = "127.0.0.1",
                    port = externalTcpServer.boundPort,
                    reconnectDelay = Duration.ofMillis(100),
                    heartbeatEnabled = true,
                    writerIdleTimeout = Duration.ofMillis(120),
                    readerIdleTimeout = Duration.ofMillis(1500),
                ),
            ),
        )

        try {
            vanClient.start()
            waitUntil(timeoutMs = 3000) { vanClient.isConnected && externalTcpServer.snapshot().activeConnections == 1 }

            // 일반 전문 응답 (32B GUID 패딩)
            val normal = vanClient.send("20270102160000001VNMK00000000001", "TRANSFER", 3000)
            assertEquals("20270102160000001VNMK00000000001RES:TRANSFER", normal.response)

            // 실무 표준 EUC-KR 고정길이 전문 왕복 (8B 전체길이 + 32B GUID + 한글 2B/자 바이트 오프셋 보존 검증)
            val fixed = vanClient.sendFixed(
                txId = "20270102160000002VNFX00000000001",
                interfaceId = "BANK_TRF",
                customerName = "홍길동",
                amount = 50_000L,
                memo = "신한카드 체크출금",
                timeoutMs = 3000,
            )
            assertEquals("0000", fixed.decoded?.responseCode)
            assertEquals("BANK_TRF", fixed.decoded?.interfaceId)
            assertEquals("홍길동", fixed.decoded?.customerName)
            assertEquals(50_000L, fixed.decoded?.amount)
            assertEquals("000000050000", fixed.decoded?.amountAtByte72)
            assertEquals("신한카드 체크출금", fixed.decoded?.memo)
            assertEquals(fixed.requestBytes.toString().padStart(8, '0'), fixed.decoded?.telegramLength)
            assertEquals(fixed.requestBytes, fixed.responseBytes)

            // 실무 표준 EUC-KR 고정길이 DELAY 시뮬레이션
            val fixedDelayed = vanClient.sendFixed(
                txId = "20270102160000003VNFX00000000002",
                interfaceId = "CARD_AUT",
                customerName = "김신한",
                amount = 15_000L,
                memo = "DELAY:120:지연정상",
                timeoutMs = 3000,
            )
            assertEquals("0000", fixedDelayed.decoded?.responseCode)
            assertEquals("김신한", fixedDelayed.decoded?.customerName)
            assertEquals("지연정상", fixedDelayed.decoded?.memo)
            assertTrue(fixedDelayed.elapsedMs >= 90L, "Expected fixed delay >= 90ms, was ${fixedDelayed.elapsedMs}ms")

            // DELAY:<ms>: 지연 응답
            val delayed = vanClient.send("20270102160000004VNMK00000000002", "DELAY:150:AUTH", 3000)
            assertEquals("20270102160000004VNMK00000000002RES:AUTH", delayed.response)
            assertTrue(delayed.elapsedMs >= 120L, "Expected delay >= 120ms, was ${delayed.elapsedMs}ms")

            // DROP 무응답 타임아웃
            assertThrows<VanRequestTimeoutException> {
                vanClient.send("20270102160000005VNMK00000000003", "DROP_ME", 250)
            }
            assertTrue(externalTcpServer.snapshot().droppedRequests >= 1)

            // Heartbeat 왕복 확인
            waitUntil(timeoutMs = 2000) { externalTcpServer.snapshot().receivedHeartbeats >= 1 }

            // HTTP API로 기본 지연 설정 변경 검증
            webClient.post()
                .uri("/api/server/config")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(UpdateServerConfigRequest(defaultDelayMs = 80, respondToHeartbeat = true))
                .exchange()
                .expectStatus().isOk
                .expectBody()
                .jsonPath("$.defaultDelayMs").isEqualTo(80)

            val configDelayed = vanClient.send("20270102160000006VNMK00000000004", "CFG_DELAY", 3000)
            assertEquals("20270102160000006VNMK00000000004RES:CFG_DELAY", configDelayed.response)
            assertTrue(configDelayed.elapsedMs >= 60L)

            // 원복 후 HTTP API로 강제 단절 트리거 + 자동 재연결 확인
            webClient.post()
                .uri("/api/server/config")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(UpdateServerConfigRequest(defaultDelayMs = 0))
                .exchange()
                .expectStatus().isOk

            webClient.post()
                .uri("/api/server/disconnect-all")
                .exchange()
                .expectStatus().isOk
                .expectBody()
                .jsonPath("$.disconnectedCount").isEqualTo(1)

            // DISCONNECT 전문 송신 시 즉시 단절 후 자동 재연결
            waitUntil(timeoutMs = 3000) { vanClient.isConnected }
            assertThrows<VanNotConnectedException> {
                vanClient.send("20270102160000007VNMK00000000005", "DISCONNECT_NOW", 2000)
            }
            waitUntil(timeoutMs = 3000) { vanClient.isConnected }
            val recovered = vanClient.send("20270102160000008VNMK00000000006", "AFTER_DISCONNECT", 3000)
            assertEquals("20270102160000008VNMK00000000006RES:AFTER_DISCONNECT", recovered.response)
        } finally {
            vanClient.stop()
        }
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

    companion object {
        @JvmStatic
        @DynamicPropertySource
        fun registerProperties(registry: DynamicPropertyRegistry) {
            registry.add("mock.institution.server.enabled") { "true" }
            registry.add("mock.institution.server.host") { "127.0.0.1" }
            registry.add("mock.institution.server.port") { "0" }
            registry.add("mock.institution.van-client.enabled") { "false" }
        }
    }
}
