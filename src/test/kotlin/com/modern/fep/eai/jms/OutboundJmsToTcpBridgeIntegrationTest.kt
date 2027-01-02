package com.modern.fep.eai.jms

import com.modern.fep.tcp.client.FepTcpClient
import com.modern.fep.tcp.client.MockExternalInstitutionServer
import jakarta.jms.BytesMessage
import jakarta.jms.ConnectionFactory
import jakarta.jms.Session
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.jms.core.JmsTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeUnit
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

@SpringBootTest
class OutboundJmsToTcpBridgeIntegrationTest {

    @Autowired
    private lateinit var connectionFactory: ConnectionFactory

    @Autowired
    private lateinit var tcpClient: FepTcpClient

    @Autowired
    private lateinit var bridge: OutboundJmsToTcpBridge

    @Autowired
    private lateinit var messageCodec: JmsMessageCodec

    @BeforeEach
    fun resetServerHandler() = runBlocking {
        mockServer.onMessage = { ctx, msg ->
            val text = String(msg, StandardCharsets.US_ASCII)
            val correlationId = text.substring(8, 40)
            val body = text.substring(40)
            when {
                body.startsWith("SLOW") || body.startsWith("HOLD") -> {
                    // 응답 보류 (타임아웃 또는 단절 테스트용)
                }

                body.startsWith("REVERSE:") -> {
                    val idx = body.removePrefix("REVERSE:").toInt()
                    val delayMs = ((30 - idx) * 6L).coerceAtLeast(10L)
                    val response = framedMsg(correlationId, "ACK:$idx")
                    ctx.executor().schedule({
                        if (ctx.channel().isActive) {
                            ctx.writeAndFlush(response)
                        }
                    }, delayMs, TimeUnit.MILLISECONDS)
                }

                else -> {
                    val response = framedMsg(correlationId, "RES:$body")
                    ctx.writeAndFlush(response)
                }
            }
        }
        tcpClient.awaitConnected(5.seconds)
    }

    @Test
    fun `고정 요청-응답 큐에서 JMSCorrelationID 매칭으로 EAI-FEP-대외기관 왕복 거래가 완료된다`() {
        val eaiJms = newTestJmsTemplate()
        val eaiGuid = "EAI-GUID-0001"
        val txId = guid32("OB", 1001)
        val requestBytes = framedMsg(txId, "TRANSFER")

        eaiJms.send(FepEaiJmsProperties.DEFAULT_REQUEST_QUEUE) { session ->
            session.createBytesMessage().apply {
                jmsCorrelationID = eaiGuid
                writeBytes(requestBytes)
            }
        }

        val reply = eaiJms.receiveSelected(
            FepEaiJmsProperties.DEFAULT_RESPONSE_QUEUE,
            "JMSCorrelationID = '$eaiGuid'",
        )
        assertNotNull(reply, "Expected reply message for $eaiGuid")
        assertTrue(reply is BytesMessage)
        assertEquals(eaiGuid, reply!!.jmsCorrelationID)
        assertTrue(reply.jmsExpiration > 0L, "Expected positive JMSExpiration (message TTL) on outbound reply")
        assertEquals(JmsMessageCodec.STATUS_OK, reply.getStringProperty(JmsMessageCodec.HEADER_FEP_STATUS))

        val responseText = String(messageCodec.extractPayload(reply), StandardCharsets.US_ASCII)
        assertEquals(String(framedMsg(txId, "RES:TRANSFER"), StandardCharsets.US_ASCII), responseText)
    }

    @Test
    fun `JMSReplyTo 헤더가 지정된 경우 고정 응답 큐 대신 해당 TemporaryQueue로 우선 회신한다`() {
        val eaiGuid = "EAI-TEMP-0002"
        val txId = guid32("OB", 1002)
        val requestBytes = framedMsg(txId, "INQUIRY")

        connectionFactory.createConnection().use { connection ->
            connection.start()
            connection.createSession(false, Session.AUTO_ACKNOWLEDGE).use { session ->
                val tempReplyQueue = session.createTemporaryQueue()
                val reqQueue = session.createQueue(FepEaiJmsProperties.DEFAULT_REQUEST_QUEUE)
                val producer = session.createProducer(reqQueue)
                val consumer = session.createConsumer(tempReplyQueue)

                val requestMessage = session.createBytesMessage().apply {
                    jmsCorrelationID = eaiGuid
                    jmsReplyTo = tempReplyQueue
                    writeBytes(requestBytes)
                }
                producer.send(requestMessage)

                val reply = consumer.receive(5_000L)
                assertNotNull(reply, "Expected reply on TemporaryQueue for $eaiGuid")
                assertEquals(eaiGuid, reply.jmsCorrelationID)
                assertEquals(JmsMessageCodec.STATUS_OK, reply.getStringProperty(JmsMessageCodec.HEADER_FEP_STATUS))
                assertEquals(
                    String(framedMsg(txId, "RES:INQUIRY"), StandardCharsets.US_ASCII),
                    String(messageCodec.extractPayload(reply), StandardCharsets.US_ASCII),
                )
            }
        }
    }

    @Test
    fun `소수 JMS 리스너 스레드(2개)로 30건 동시 역순 멀티플렉싱 거래를 정확히 매칭한다`() = runBlocking {
        val results = (1..30).map { idx ->
            async(Dispatchers.IO) {
                val eaiJms = newTestJmsTemplate()
                val eaiGuid = "EAI-MULTI-${idx.toString().padStart(4, '0')}"
                val txId = guid32("OB", 2000 + idx)
                val requestBytes = framedMsg(txId, "REVERSE:$idx")

                eaiJms.send(FepEaiJmsProperties.DEFAULT_REQUEST_QUEUE) { session ->
                    session.createBytesMessage().apply {
                        jmsCorrelationID = eaiGuid
                        writeBytes(requestBytes)
                    }
                }

                val reply = eaiJms.receiveSelected(
                    FepEaiJmsProperties.DEFAULT_RESPONSE_QUEUE,
                    "JMSCorrelationID = '$eaiGuid'",
                )
                assertNotNull(reply, "Missing reply for $eaiGuid")
                assertEquals(JmsMessageCodec.STATUS_OK, reply!!.getStringProperty(JmsMessageCodec.HEADER_FEP_STATUS))
                idx to String(messageCodec.extractPayload(reply), StandardCharsets.US_ASCII)
            }
        }.awaitAll()

        results.forEach { (idx, responseText) ->
            val expectedTxId = guid32("OB", 2000 + idx)
            assertEquals(String(framedMsg(expectedTxId, "ACK:$idx"), StandardCharsets.US_ASCII), responseText)
        }

        waitUntil(timeoutMs = 2000) { bridge.inFlightCount == 0 }
        assertEquals(0, tcpClient.pendingRequestCount)
    }

    @Test
    fun `대외기관 응답 타임아웃 시 EAI로 TIMEOUT 오류 응답을 즉시 회신하고 세마포어를 반환한다`() = runBlocking {
        val eaiJms = newTestJmsTemplate()
        val eaiGuid = "EAI-TIMEOUT-0003"
        val requestBytes = framedMsg(guid32("OB", 3001), "SLOW")

        eaiJms.send(FepEaiJmsProperties.DEFAULT_REQUEST_QUEUE) { session ->
            session.createBytesMessage().apply {
                jmsCorrelationID = eaiGuid
                writeBytes(requestBytes)
            }
        }

        val reply = eaiJms.receiveSelected(
            FepEaiJmsProperties.DEFAULT_RESPONSE_QUEUE,
            "JMSCorrelationID = '$eaiGuid'",
        )
        assertNotNull(reply, "Expected error reply for timed-out transaction")
        assertEquals(eaiGuid, reply!!.jmsCorrelationID)
        assertEquals(JmsMessageCodec.STATUS_ERROR, reply.getStringProperty(JmsMessageCodec.HEADER_FEP_STATUS))
        assertEquals(JmsMessageCodec.ERROR_TIMEOUT, reply.getStringProperty(JmsMessageCodec.HEADER_FEP_ERROR_CODE))

        waitUntil(timeoutMs = 2000) { bridge.inFlightCount == 0 && tcpClient.pendingRequestCount == 0 }
    }

    @Test
    fun `대외기관 연결 단절 시 EAI로 CONNECTION_CLOSED 오류를 즉시 회신하고 재연결 후 정상 복구한다`() = runBlocking {
        val eaiJms = newTestJmsTemplate()
        val eaiGuid = "EAI-DISCONN-0004"

        eaiJms.send(FepEaiJmsProperties.DEFAULT_REQUEST_QUEUE) { session ->
            session.createBytesMessage().apply {
                jmsCorrelationID = eaiGuid
                writeBytes(framedMsg(guid32("OB", 4001), "HOLD"))
            }
        }

        waitUntil(timeoutMs = 2000) { tcpClient.pendingRequestCount == 1 }

        // 대외기관 측 강제 연결 종료 -> EAI로 CONNECTION_CLOSED Fail-Fast 회신
        mockServer.disconnectAllClients()

        val errorReply = eaiJms.receiveSelected(
            FepEaiJmsProperties.DEFAULT_RESPONSE_QUEUE,
            "JMSCorrelationID = '$eaiGuid'",
        )
        assertNotNull(errorReply)
        assertEquals(JmsMessageCodec.STATUS_ERROR, errorReply!!.getStringProperty(JmsMessageCodec.HEADER_FEP_STATUS))
        assertEquals(
            JmsMessageCodec.ERROR_CONNECTION_CLOSED,
            errorReply.getStringProperty(JmsMessageCodec.HEADER_FEP_ERROR_CODE),
        )

        // 자동 재연결 대기 후 후속 EAI 거래 정상 처리 검증
        tcpClient.awaitConnected(5.seconds)

        val recoveredGuid = "EAI-RECOVER-0005"
        val recTxId = guid32("OB", 4002)
        eaiJms.send(FepEaiJmsProperties.DEFAULT_REQUEST_QUEUE) { session ->
            session.createBytesMessage().apply {
                jmsCorrelationID = recoveredGuid
                writeBytes(framedMsg(recTxId, "AFTER_RECONNECT"))
            }
        }

        val recoveredReply = eaiJms.receiveSelected(
            FepEaiJmsProperties.DEFAULT_RESPONSE_QUEUE,
            "JMSCorrelationID = '$recoveredGuid'",
        )
        assertNotNull(recoveredReply)
        assertEquals(JmsMessageCodec.STATUS_OK, recoveredReply!!.getStringProperty(JmsMessageCodec.HEADER_FEP_STATUS))
        assertEquals(
            String(framedMsg(recTxId, "RES:AFTER_RECONNECT"), StandardCharsets.US_ASCII),
            String(messageCodec.extractPayload(recoveredReply), StandardCharsets.US_ASCII),
        )
    }

    private fun guid32(tag: String, seq: Int): String =
        "20270102160000000OB${tag.padEnd(4, '0').substring(0, 4)}${seq.toString().padStart(9, '0')}"

    private fun framedMsg(guid32: String, body: String): ByteArray {
        val raw = guid32 + body
        val total = (8 + raw.length).toString().padStart(8, '0')
        return (total + raw).toByteArray(StandardCharsets.US_ASCII)
    }

    private fun newTestJmsTemplate(): JmsTemplate = JmsTemplate(connectionFactory).apply {
        receiveTimeout = 5_000L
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
        private lateinit var mockServer: MockExternalInstitutionServer
        private var mockServerPort: Int = 0

        @JvmStatic
        @BeforeAll
        fun startMockServer() {
            mockServer = MockExternalInstitutionServer()
            mockServerPort = mockServer.start(0)
        }

        @JvmStatic
        @AfterAll
        fun stopMockServer() {
            mockServer.close()
        }

        @JvmStatic
        @DynamicPropertySource
        fun registerProperties(registry: DynamicPropertyRegistry) {
            registry.add("fep.tcp.client.enabled") { "true" }
            registry.add("fep.tcp.client.name") { "eai-e2e-client" }
            registry.add("fep.tcp.client.host") { "127.0.0.1" }
            registry.add("fep.tcp.client.port") { mockServerPort }
            registry.add("fep.tcp.client.heartbeat.enabled") { "false" }
            registry.add("fep.tcp.client.reconnect.initial-delay") { "100ms" }
            registry.add("fep.tcp.client.reconnect.max-delay") { "300ms" }
            registry.add("fep.tcp.client.reconnect.jitter-factor") { "0.0" }

            registry.add("fep.eai.jms.enabled") { "true" }
            registry.add("fep.eai.jms.mode") { "STATEFUL" }
            registry.add("fep.eai.jms.listener-concurrency") { "2-2" }
            registry.add("fep.eai.jms.max-in-flight-requests") { "64" }
            registry.add("fep.eai.jms.request-timeout") { "400ms" }
        }
    }
}
