package com.modern.fep.eai.jms

import com.modern.fep.tcp.client.FepTcpClient
import com.modern.fep.tcp.client.MockExternalInstitutionServer
import jakarta.jms.ConnectionFactory
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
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
class StatelessJmsTcpBridgeIntegrationTest {

    @Autowired
    private lateinit var connectionFactory: ConnectionFactory

    @Autowired
    private lateinit var tcpClient: FepTcpClient

    @Autowired
    private lateinit var bridge: StatelessJmsTcpBridge

    @Autowired
    private lateinit var messageCodec: JmsMessageCodec

    @BeforeEach
    fun resetServerHandler() = runBlocking {
        mockServer.onMessage = { ctx, msg ->
            val text = String(msg, StandardCharsets.US_ASCII)
            val correlationId = text.substring(8, 40)
            val body = text.substring(40)
            when {
                body.startsWith("DROP") -> {
                    // 대외기관 무응답 시뮬레이션
                }

                body.startsWith("REVERSE:") -> {
                    val idx = body.removePrefix("REVERSE:").toInt()
                    val delayMs = ((30 - idx) * 5L).coerceAtLeast(10L)
                    val response = framedMsg(correlationId, "STATELESS_OK:$idx")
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
    fun `STATELESS 모드에서 GUID 인메모리 바인딩 없이 30건 동시 송수신이 정상 완료된다`() = runBlocking {
        val beforeSent = bridge.sentCount
        val beforeReceived = bridge.receivedCount

        val results = (1..30).map { idx ->
            async(Dispatchers.IO) {
                val eaiJms = newTestJmsTemplate()
                val txId = guid32("ST", 1000 + idx)
                val requestBytes = framedMsg(txId, "REVERSE:$idx")

                eaiJms.send(FepEaiJmsProperties.DEFAULT_REQUEST_QUEUE) { session ->
                    session.createBytesMessage().apply {
                        writeBytes(requestBytes)
                    }
                }

                // 계정계(앞단)가 직접 응답 큐에서 본인 거래고유번호로 응답을 수신
                val reply = eaiJms.receiveSelected(
                    FepEaiJmsProperties.DEFAULT_RESPONSE_QUEUE,
                    "JMSCorrelationID = '$txId'",
                )
                assertNotNull(reply, "Missing stateless reply for $txId")
                assertEquals(JmsMessageCodec.STATUS_OK, reply!!.getStringProperty(JmsMessageCodec.HEADER_FEP_STATUS))
                idx to String(messageCodec.extractPayload(reply), StandardCharsets.US_ASCII)
            }
        }.awaitAll()

        results.forEach { (idx, responseText) ->
            val expectedTxId = guid32("ST", 1000 + idx)
            assertEquals(String(framedMsg(expectedTxId, "STATELESS_OK:$idx"), StandardCharsets.US_ASCII), responseText)
        }

        // 핵심 검증: FEP 메모리에 어떤 GUID도 바인딩되지 않음
        assertEquals(0, tcpClient.pendingRequestCount)
        assertTrue(bridge.sentCount >= beforeSent + 30)
        assertTrue(bridge.receivedCount >= beforeReceived + 30)
    }

    @Test
    fun `대외기관이 무응답이면 FEP는 타임아웃 오류를 생성하지 않고 앞단(계정계)이 타임아웃을 판정한다`() = runBlocking {
        val eaiJms = newTestJmsTemplate(receiveTimeoutMs = 400L)
        val droppedTxId = guid32("ST", 8001)

        eaiJms.send(FepEaiJmsProperties.DEFAULT_REQUEST_QUEUE) { session ->
            session.createBytesMessage().apply {
                writeBytes(framedMsg(droppedTxId, "DROP"))
            }
        }

        // Stateless 모드에서는 FEP가 오류 응답을 만들어 보내지 않으므로 앞단 receive가 null(타임아웃) 반환
        val reply = eaiJms.receiveSelected(
            FepEaiJmsProperties.DEFAULT_RESPONSE_QUEUE,
            "JMSCorrelationID = '$droppedTxId'",
        )
        assertNull(reply, "Stateless FEP must not synthesize timeout error replies")
        assertEquals(0, tcpClient.pendingRequestCount)

        // 앞선 무응답 거래가 남아있어도 후속 거래는 영향 없이 정상 송수신
        val nextTxId = guid32("ST", 8002)
        val normalJms = newTestJmsTemplate(receiveTimeoutMs = 5_000L)
        normalJms.send(FepEaiJmsProperties.DEFAULT_REQUEST_QUEUE) { session ->
            session.createBytesMessage().apply {
                writeBytes(framedMsg(nextTxId, "ALIVE"))
            }
        }
        val nextReply = normalJms.receiveSelected(
            FepEaiJmsProperties.DEFAULT_RESPONSE_QUEUE,
            "JMSCorrelationID = '$nextTxId'",
        )
        assertNotNull(nextReply)
        assertEquals(
            String(framedMsg(nextTxId, "RES:ALIVE"), StandardCharsets.US_ASCII),
            String(messageCodec.extractPayload(nextReply!!), StandardCharsets.US_ASCII),
        )
    }

    @Test
    fun `대외기관 단절 후 자동 재연결되면 송수신 분리 파이프라인이 즉시 정상 복구된다`() = runBlocking {
        mockServer.disconnectAllClients()
        delay(150.milliseconds)
        tcpClient.awaitConnected(5.seconds)

        val txId = guid32("ST", 9001)
        val eaiJms = newTestJmsTemplate()
        eaiJms.send(FepEaiJmsProperties.DEFAULT_REQUEST_QUEUE) { session ->
            session.createBytesMessage().apply {
                writeBytes(framedMsg(txId, "RECONNECTED"))
            }
        }

        val reply = eaiJms.receiveSelected(
            FepEaiJmsProperties.DEFAULT_RESPONSE_QUEUE,
            "JMSCorrelationID = '$txId'",
        )
        assertNotNull(reply)
        assertEquals(
            String(framedMsg(txId, "RES:RECONNECTED"), StandardCharsets.US_ASCII),
            String(messageCodec.extractPayload(reply!!), StandardCharsets.US_ASCII),
        )
        assertEquals(0, tcpClient.pendingRequestCount)
    }

    private fun guid32(tag: String, seq: Int): String =
        "20270102160000000OB${tag.padEnd(4, '0').substring(0, 4)}${seq.toString().padStart(9, '0')}"

    private fun framedMsg(guid32: String, body: String): ByteArray {
        val raw = guid32 + body
        val total = (8 + raw.length).toString().padStart(8, '0')
        return (total + raw).toByteArray(StandardCharsets.US_ASCII)
    }

    private fun newTestJmsTemplate(receiveTimeoutMs: Long = 5_000L): JmsTemplate =
        JmsTemplate(connectionFactory).apply {
            receiveTimeout = receiveTimeoutMs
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
            registry.add("fep.tcp.client.name") { "stateless-e2e-client" }
            registry.add("fep.tcp.client.host") { "127.0.0.1" }
            registry.add("fep.tcp.client.port") { mockServerPort }
            registry.add("fep.tcp.client.heartbeat.enabled") { "false" }
            registry.add("fep.tcp.client.reconnect.initial-delay") { "100ms" }
            registry.add("fep.tcp.client.reconnect.max-delay") { "300ms" }
            registry.add("fep.tcp.client.reconnect.jitter-factor") { "0.0" }

            registry.add("fep.eai.jms.enabled") { "true" }
            registry.add("fep.eai.jms.mode") { "STATELESS" }
            registry.add("fep.eai.jms.listener-concurrency") { "2-2" }
            registry.add("fep.eai.jms.stateless.sender-threads") { "2" }
            registry.add("fep.eai.jms.stateless.receiver-threads") { "2" }
        }
    }
}
