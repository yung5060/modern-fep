package com.modern.fep.mock.core

import com.modern.fep.mock.codec.FixedLengthEucKrTelegram
import com.modern.fep.mock.web.CoreOutboundSendRequest
import com.modern.fep.mock.web.FixedTelegramSendRequest
import com.modern.fep.mock.web.UpdateCoreConfigRequest
import jakarta.jms.BytesMessage
import jakarta.jms.ConnectionFactory
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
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
import org.springframework.jms.core.SessionCallback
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

        val g1 = "20270102160000001VNTEST000000001"
        val g2 = "20270102160000002VNTEST000000002"
        val g3 = "20270102160000003VNTEST000000003"
        val g4 = "20270102160000004VNTEST000000004"

        // 1) 일반 승인 요청
        sendInboundRequest(jms, g1, "ch-van-01", "${g1}AUTH:10000")
        val okReply = jms.receiveSelected("FEP.INBOUND.RES.Q", "JMSCorrelationID = '$g1'")
        assertNotNull(okReply)
        assertTrue(okReply!!.jmsExpiration > 0L, "Expected positive JMSExpiration on mock core inbound reply")
        assertEquals("ch-van-01", okReply.getStringProperty(MockCoreApprovalSimulator.HEADER_FEP_SOURCE_CHANNEL_ID))
        assertEquals("${g1}APPROVED:AUTH:10000", readBytesText(okReply as BytesMessage))

        // 2) DELAY:<ms>: 지연 승인 요청
        val startedAt = System.nanoTime()
        sendInboundRequest(jms, g2, "ch-van-02", "${g2}DELAY:120:AUTH:20000")
        val delayedReply = jms.receiveSelected("FEP.INBOUND.RES.Q", "JMSCorrelationID = '$g2'")
        val elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt)
        assertNotNull(delayedReply)
        assertEquals("ch-van-02", delayedReply!!.getStringProperty(MockCoreApprovalSimulator.HEADER_FEP_SOURCE_CHANNEL_ID))
        assertEquals("${g2}APPROVED:AUTH:20000", readBytesText(delayedReply as BytesMessage))
        assertTrue(elapsedMs >= 90L, "Expected delay >= 90ms, took ${elapsedMs}ms")

        // 3) DECLINE 거절 요청
        sendInboundRequest(jms, g3, "ch-van-03", "${g3}DECLINE:LIMIT")
        val declineReply = jms.receiveSelected("FEP.INBOUND.RES.Q", "JMSCorrelationID = '$g3'")
        assertNotNull(declineReply)
        assertEquals("${g3}DECLINED:DECLINE:LIMIT", readBytesText(declineReply as BytesMessage))

        // 4) DROP 무응답 요청
        val shortJms = JmsTemplate(connectionFactory).apply { receiveTimeout = 300L }
        sendInboundRequest(shortJms, g4, "ch-van-04", "${g4}DROP_TEST")
        val droppedReply = shortJms.receiveSelected("FEP.INBOUND.RES.Q", "JMSCorrelationID = '$g4'")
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

    @Test
    fun `POST api-core-outbound-send로 당발 요청을 발행하고 RES_Q 응답 및 타임아웃 504를 수신한다`() {
        runBlocking {
            val webClient = WebTestClient.bindToApplicationContext(applicationContext).build()
            val fepResponder = launch(Dispatchers.IO) {
                val jms = JmsTemplate(connectionFactory).apply { receiveTimeout = 3_000L }
                val req = jms.receive("FEP.OUTBOUND.REQ.Q") ?: return@launch
                assertTrue(req.jmsExpiration > 0L, "Expected positive JMSExpiration on mock core outbound request")
                val corrId = req.jmsCorrelationID
                val reqText = readBytesText(req as BytesMessage)
                val bodyWithoutLen = reqText.substring(FixedLengthEucKrTelegram.TOTAL_LENGTH_FIELD_LENGTH)
                val replyBytes = FixedLengthEucKrTelegram.wrapWithTotalLength(
                    "${bodyWithoutLen}_RES".toByteArray(StandardCharsets.UTF_8),
                )
                jms.send("FEP.OUTBOUND.RES.Q") { session ->
                    session.createBytesMessage().apply {
                        jmsCorrelationID = corrId
                        setStringProperty("FEP_STATUS", "OK")
                        writeBytes(replyBytes)
                    }
                }
            }

            val obGuid77 = "20270102160000077OBTEST000000077"
            val obGuid78 = "20270102160000078OBTEST000000078"

            // 1) 정상 당발 왕복 (200 OK)
            webClient.post()
                .uri("/api/core/outbound/send")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(CoreOutboundSendRequest(txId = obGuid77, body = "TRANSFER:50000", timeoutMs = 3000))
                .exchange()
                .expectStatus().isOk
                .expectBody()
                .jsonPath("$.txId").isEqualTo(obGuid77)
                .jsonPath("$.response").isEqualTo("${obGuid77}TRANSFER:50000_RES")
                .jsonPath("$.fepStatus").isEqualTo("OK")

            fepResponder.join()

            // 2) 응답 없을 시 504 GATEWAY_TIMEOUT
            webClient.post()
                .uri("/api/core/outbound/send")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(CoreOutboundSendRequest(txId = obGuid78, body = "DROP", timeoutMs = 250))
                .exchange()
                .expectStatus().isEqualTo(504)
                .expectBody()
                .jsonPath("$.error").isEqualTo("TIMEOUT")
        }
    }

    @Test
    fun `EUC-KR 고정길이 전문의 타발 승인-거절 처리와 POST api-core-outbound-send-fixed가 바이트 오프셋을 보존한다`() {
        runBlocking {
            val jms = JmsTemplate(connectionFactory).apply { receiveTimeout = 3_000L }

            val fx101 = "20270102160000101VNFX00000000101"
            val fx102 = "20270102160000102VNFX00000000102"
            val ob199 = "20270102160000199OBFX00000000199"

            // 1) 타발 EUC-KR 고정길이 정상 승인 -> 0000 응답 및 한글 바이트 원형 보존
            val reqOk = FixedLengthEucKrTelegram.encode(
                guid = fx101,
                interfaceId = "CARD_AUT",
                customerName = "홍길동",
                amount = 32_500L,
                memo = "편의점결제",
            )
            jms.send("FEP.INBOUND.REQ.Q") { session ->
                session.createBytesMessage().apply {
                    jmsCorrelationID = fx101
                    setStringProperty(MockCoreApprovalSimulator.HEADER_FEP_SOURCE_CHANNEL_ID, "ch-fixed-1")
                    writeBytes(reqOk)
                }
            }
            val resOkMsg = jms.receiveSelected("FEP.INBOUND.RES.Q", "JMSCorrelationID = '$fx101'") as BytesMessage
            val resOkBytes = ByteArray(resOkMsg.bodyLength.toInt()).also { resOkMsg.readBytes(it) }
            val decodedOk = FixedLengthEucKrTelegram.decodeOrNull(resOkBytes)
            assertNotNull(decodedOk)
            assertEquals("0000", decodedOk!!.responseCode)
            assertEquals("홍길동", decodedOk.customerName)
            assertEquals("000000032500", decodedOk.amountAtByte72)
            assertEquals("편의점결제", decodedOk.memo)

            // 2) 타발 EUC-KR 고정길이 거절(DECLINE) -> 9001 응답
            val reqDecline = FixedLengthEucKrTelegram.encode(
                guid = fx102,
                interfaceId = "CARD_AUT",
                customerName = "이영희",
                amount = 999_000L,
                memo = "DECLINE:한도초과",
            )
            jms.send("FEP.INBOUND.REQ.Q") { session ->
                session.createBytesMessage().apply {
                    jmsCorrelationID = fx102
                    setStringProperty(MockCoreApprovalSimulator.HEADER_FEP_SOURCE_CHANNEL_ID, "ch-fixed-2")
                    writeBytes(reqDecline)
                }
            }
            val resDeclineMsg = jms.receiveSelected("FEP.INBOUND.RES.Q", "JMSCorrelationID = '$fx102'") as BytesMessage
            val resDeclineBytes = ByteArray(resDeclineMsg.bodyLength.toInt()).also { resDeclineMsg.readBytes(it) }
            val decodedDecline = FixedLengthEucKrTelegram.decodeOrNull(resDeclineBytes)
            assertEquals("9001", decodedDecline?.responseCode)
            assertEquals("이영희", decodedDecline?.customerName)

            // 3) POST /api/core/outbound/send-fixed 검증
            val webClient = WebTestClient.bindToApplicationContext(applicationContext).build()
            val fepEcho = launch(Dispatchers.IO) {
                val workerJms = JmsTemplate(connectionFactory).apply { receiveTimeout = 3_000L }
                val inbound = workerJms.receive("FEP.OUTBOUND.REQ.Q") as? BytesMessage ?: return@launch
                val corrId = inbound.jmsCorrelationID
                val reqBytes = ByteArray(inbound.bodyLength.toInt()).also { inbound.readBytes(it) }
                val resBytes = FixedLengthEucKrTelegram.buildResponse(reqBytes, FixedLengthEucKrTelegram.CODE_SUCCESS)
                workerJms.send("FEP.OUTBOUND.RES.Q") { session ->
                    session.createBytesMessage().apply {
                        jmsCorrelationID = corrId
                        setStringProperty("FEP_STATUS", "OK")
                        writeBytes(resBytes)
                    }
                }
            }

            webClient.post()
                .uri("/api/core/outbound/send-fixed")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(
                    FixedTelegramSendRequest(
                        txId = ob199,
                        interfaceId = "BANK_TRF",
                        customerName = "김신한",
                        amount = 75_000L,
                        memo = "체크계좌출금",
                        timeoutMs = 3000,
                    ),
                )
                .exchange()
                .expectStatus().isOk
                .expectBody()
                .jsonPath("$.txId").isEqualTo(ob199)
                .jsonPath("$.fepStatus").isEqualTo("OK")
                .jsonPath("$.decoded.responseCode").isEqualTo("0000")
                .jsonPath("$.decoded.interfaceId").isEqualTo("BANK_TRF")
                .jsonPath("$.decoded.customerName").isEqualTo("김신한")
                .jsonPath("$.decoded.amount").isEqualTo(75_000)
                .jsonPath("$.decoded.amountAtByte72").isEqualTo("000000075000")
                .jsonPath("$.decoded.memo").isEqualTo("체크계좌출금")

            fepEcho.join()

            // 4) 3.5MB 대용량 HTTP JSON 요청이 WebFlux 10MB 코덱 버퍼로 정상 왕복되는지 검증
            val largeWebClient = WebTestClient.bindToApplicationContext(applicationContext)
                .configureClient()
                .codecs { it.defaultCodecs().maxInMemorySize(10 * 1024 * 1024) }
                .build()
            val largeEcho = launch(Dispatchers.IO) {
                val workerJms = JmsTemplate(connectionFactory)
                val received = workerJms.execute(
                    SessionCallback { session ->
                        val queue = session.createQueue("FEP.OUTBOUND.REQ.Q")
                        session.createConsumer(queue).use { consumer ->
                            val msg = consumer.receive(5_000L) as? BytesMessage ?: return@SessionCallback null
                            val bytes = ByteArray(msg.bodyLength.toInt()).also { msg.readBytes(it) }
                            msg.jmsCorrelationID to bytes
                        }
                    },
                    true,
                ) ?: return@launch
                val (corrId, reqBytes) = received
                val resBytes = FixedLengthEucKrTelegram.buildResponse(reqBytes, FixedLengthEucKrTelegram.CODE_SUCCESS)
                workerJms.send("FEP.OUTBOUND.RES.Q") { session ->
                    session.createBytesMessage().apply {
                        jmsCorrelationID = corrId
                        setStringProperty("FEP_STATUS", "OK")
                        writeBytes(resBytes)
                    }
                }
            }
            val largeMemo = "대용량정산내역행_0123456789ABCDEF|".repeat(108_000) // ~3.50 MiB EUC-KR
            val obBig = "20270102170500001OBBIG0000000001"
            largeWebClient.post()
                .uri("/api/core/outbound/send-fixed")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(
                    FixedTelegramSendRequest(
                        txId = obBig,
                        interfaceId = "BATCH_TX",
                        customerName = "홍길동",
                        amount = 50_000_000L,
                        memo = largeMemo,
                        timeoutMs = 10_000,
                    ),
                )
                .exchange()
                .expectStatus().isOk
                .expectBody()
                .jsonPath("$.txId").isEqualTo(obBig)
                .jsonPath("$.requestBytes").isEqualTo(3_672_084)
                .jsonPath("$.responseBytes").isEqualTo(3_672_084)
                .jsonPath("$.decoded.responseCode").isEqualTo("0000")
                .jsonPath("$.decoded.telegramLength").isEqualTo("03672084")

            largeEcho.join()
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
            registry.add("spring.artemis.embedded.queues") {
                "FEP.INBOUND.REQ.Q,FEP.INBOUND.RES.Q,FEP.OUTBOUND.REQ.Q,FEP.OUTBOUND.RES.Q"
            }
            registry.add("mock.institution.server.enabled") { "false" }
            registry.add("mock.institution.van-client.enabled") { "false" }
            registry.add("mock.institution.core-simulator.enabled") { "true" }
        }
    }
}
