package com.modern.fep.mock.core

import com.modern.fep.mock.web.UpdateCoreConfigRequest
import jakarta.jms.BytesMessage
import jakarta.jms.ConnectionFactory
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.ApplicationContext
import org.springframework.http.MediaType
import org.springframework.jms.core.JmsTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeUnit
import kotlin.time.Duration.Companion.milliseconds

@SpringBootTest
class MockCoreApprovalSimulatorIntegrationTest {

    @Autowired
    private lateinit var connectionFactory: ConnectionFactory

    @Autowired
    private lateinit var simulator: MockCoreApprovalSimulator

    @Autowired
    private lateinit var applicationContext: ApplicationContext

    @Test
    fun `Mock 내부 승인계가 FEP_SOURCE_CHANNEL_ID를 유지하며 승인-지연-거절-무응답 시뮬레이션을 처리한다`() {
        runBlocking {
        val jms = JmsTemplate(connectionFactory).apply { receiveTimeout = 3_000L }

        // 1) 일반 승인 요청
        sendInboundRequest(jms, "VN0000000001", "ch-van-01", "VN0000000001AUTH:10000")
        val okReply = jms.receiveSelected("FEP.INBOUND.RES.Q", "JMSCorrelationID = 'VN0000000001'")
        assertNotNull(okReply)
        assertEquals("ch-van-01", okReply!!.getStringProperty(MockCoreApprovalSimulator.HEADER_FEP_SOURCE_CHANNEL_ID))
        assertEquals("VN0000000001APPROVED:AUTH:10000", readBytesText(okReply as BytesMessage))

        // 2) DELAY:<ms>: 지연 승인 요청
        val startedAt = System.nanoTime()
        sendInboundRequest(jms, "VN0000000002", "ch-van-02", "VN0000000002DELAY:120:AUTH:20000")
        val delayedReply = jms.receiveSelected("FEP.INBOUND.RES.Q", "JMSCorrelationID = 'VN0000000002'")
        val elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt)
        assertNotNull(delayedReply)
        assertEquals("ch-van-02", delayedReply!!.getStringProperty(MockCoreApprovalSimulator.HEADER_FEP_SOURCE_CHANNEL_ID))
        assertEquals("VN0000000002APPROVED:AUTH:20000", readBytesText(delayedReply as BytesMessage))
        assertTrue(elapsedMs >= 90L, "Expected delay >= 90ms, took ${elapsedMs}ms")

        // 3) DECLINE 거절 요청
        sendInboundRequest(jms, "VN0000000003", "ch-van-03", "VN0000000003DECLINE:LIMIT")
        val declineReply = jms.receiveSelected("FEP.INBOUND.RES.Q", "JMSCorrelationID = 'VN0000000003'")
        assertNotNull(declineReply)
        assertEquals("VN0000000003DECLINED:DECLINE:LIMIT", readBytesText(declineReply as BytesMessage))

        // 4) DROP 무응답 요청
        val shortJms = JmsTemplate(connectionFactory).apply { receiveTimeout = 300L }
        sendInboundRequest(shortJms, "VN0000000004", "ch-van-04", "VN0000000004DROP_TEST")
        val droppedReply = shortJms.receiveSelected("FEP.INBOUND.RES.Q", "JMSCorrelationID = 'VN0000000004'")
        assertNull(droppedReply)

        waitUntil(timeoutMs = 2000) { simulator.snapshot().droppedRequests >= 1L }

        // 5) HTTP 제어 API로 상태 조회 및 지연 설정 변경 검증
        val webClient = WebTestClient.bindToApplicationContext(applicationContext).build()
        webClient.post()
            .uri("/api/core/config")
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(UpdateCoreConfigRequest(defaultDelayMs = 50))
            .exchange()
            .expectStatus().isOk
            .expectBody()
            .jsonPath("$.defaultDelayMs").isEqualTo(50)

        webClient.get()
            .uri("/api/status")
            .exchange()
            .expectStatus().isOk
            .expectBody()
            .jsonPath("$.coreSimulator.enabled").isEqualTo(true)
            .jsonPath("$.coreSimulator.defaultDelayMs").isEqualTo(50)
        }
    }

    private fun sendInboundRequest(jms: JmsTemplate, correlationId: String, channelId: String, body: String) {
        jms.send("FEP.INBOUND.REQ.Q") { session ->
            session.createBytesMessage().apply {
                jmsCorrelationID = correlationId
                setStringProperty(MockCoreApprovalSimulator.HEADER_FEP_SOURCE_CHANNEL_ID, channelId)
                writeBytes(body.toByteArray(StandardCharsets.UTF_8))
            }
        }
    }

    private fun readBytesText(message: BytesMessage): String {
        val bytes = ByteArray(message.bodyLength.toInt())
        message.readBytes(bytes)
        return String(bytes, StandardCharsets.UTF_8)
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
            registry.add("spring.artemis.mode") { "embedded" }
            registry.add("spring.artemis.embedded.persistent") { "false" }
            registry.add("spring.artemis.embedded.queues") { "FEP.INBOUND.REQ.Q,FEP.INBOUND.RES.Q" }
            registry.add("mock.institution.server.enabled") { "false" }
            registry.add("mock.institution.van-client.enabled") { "false" }
            registry.add("mock.institution.core-simulator.enabled") { "true" }
        }
    }
}
