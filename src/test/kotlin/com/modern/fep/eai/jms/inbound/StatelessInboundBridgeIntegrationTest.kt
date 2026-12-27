package com.modern.fep.eai.jms.inbound

import com.modern.fep.eai.jms.JmsMessageCodec
import com.modern.fep.tcp.client.FepTcpClientConfig
import com.modern.fep.tcp.client.HeartbeatConfig
import com.modern.fep.tcp.client.NettyPersistentTcpClient
import com.modern.fep.tcp.server.FepTcpServer
import jakarta.jms.ConnectionFactory
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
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
class StatelessInboundBridgeIntegrationTest {

    @Autowired
    private lateinit var tcpServer: FepTcpServer

    @Autowired
    private lateinit var bridge: StatelessInboundTcpToJmsBridge

    @Autowired
    private lateinit var connectionFactory: ConnectionFactory

    @Autowired
    private lateinit var messageCodec: JmsMessageCodec

    @Test
    fun `STATELESS 타발 모드에서 다중 VAN 동시 승인 요청 30건이 내부 승인계를 거쳐 각 원 VAN 소켓으로 정확히 회신된다`() = runBlocking {
        val coreScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
        val coreJms = JmsTemplate(connectionFactory).apply { receiveTimeout = 200L }

        // Mock 내부 승인계(Core): FEP.INBOUND.REQ.Q 소비 → FEP_SOURCE_CHANNEL_ID 유지해 FEP.INBOUND.RES.Q로 역순 응답
        val coreWorker = coreScope.launch {
            while (isActive) {
                val reqMsg = coreJms.receive(FepInboundEaiJmsProperties.DEFAULT_REQUEST_QUEUE) ?: continue
                val sourceChannelId = reqMsg.getStringProperty(JmsMessageCodec.HEADER_FEP_SOURCE_CHANNEL_ID)
                val correlationId = reqMsg.jmsCorrelationID
                val payload = messageCodec.extractPayload(reqMsg)
                val reqText = String(payload, StandardCharsets.US_ASCII)
                val txId = reqText.substring(0, 12)
                val body = reqText.substring(12)

                coreScope.launch {
                    val seq = body.substringAfter(":").toInt()
                    delay(((16 - seq) * 5L).coerceAtLeast(5L).milliseconds)
                    val responseBytes = "${txId}APPROVED($body)".toByteArray(StandardCharsets.US_ASCII)
                    coreJms.send(FepInboundEaiJmsProperties.DEFAULT_RESPONSE_QUEUE) { session ->
                        session.createBytesMessage().apply {
                            if (!correlationId.isNullOrBlank()) {
                                jmsCorrelationID = correlationId
                            }
                            setStringProperty(JmsMessageCodec.HEADER_FEP_SOURCE_CHANNEL_ID, sourceChannelId)
                            writeBytes(responseBytes)
                        }
                    }
                }
            }
        }

        val vanA = NettyPersistentTcpClient(
            config = FepTcpClientConfig(
                name = "van-a-stateless",
                port = tcpServer.boundPort,
                requestTimeout = 5.seconds,
                heartbeat = HeartbeatConfig(enabled = false),
            ),
        )
        val vanB = NettyPersistentTcpClient(
            config = FepTcpClientConfig(
                name = "van-b-stateless",
                port = tcpServer.boundPort,
                requestTimeout = 5.seconds,
                heartbeat = HeartbeatConfig(enabled = false),
            ),
        )

        val beforeForwarded = bridge.forwardedToEaiCount
        val beforeReplied = bridge.repliedToExternalCount

        try {
            vanA.start()
            vanB.start()
            vanA.awaitConnected(3.seconds)
            vanB.awaitConnected(3.seconds)
            waitUntil(timeoutMs = 2000) { tcpServer.activeConnectionCount == 2 }

            val tasksA = (1..15).map { idx ->
                async {
                    val txId = "IA" + idx.toString().padStart(10, '0')
                    val res = vanA.send("${txId}VANA:$idx".toByteArray(StandardCharsets.US_ASCII))
                    idx to String(res, StandardCharsets.US_ASCII)
                }
            }
            val tasksB = (1..15).map { idx ->
                async {
                    val txId = "IB" + idx.toString().padStart(10, '0')
                    val res = vanB.send("${txId}VANB:$idx".toByteArray(StandardCharsets.US_ASCII))
                    idx to String(res, StandardCharsets.US_ASCII)
                }
            }

            tasksA.awaitAll().forEach { (idx, resText) ->
                val expectedId = "IA" + idx.toString().padStart(10, '0')
                assertEquals("${expectedId}APPROVED(VANA:$idx)", resText)
            }
            tasksB.awaitAll().forEach { (idx, resText) ->
                val expectedId = "IB" + idx.toString().padStart(10, '0')
                assertEquals("${expectedId}APPROVED(VANB:$idx)", resText)
            }

            assertTrue(bridge.forwardedToEaiCount >= beforeForwarded + 30)
            assertTrue(bridge.repliedToExternalCount >= beforeReplied + 30)
            assertEquals(0L, bridge.replyFailureCount)
        } finally {
            coreWorker.cancel()
            coreScope.cancel()
            vanA.stop()
            vanB.stop()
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
            registry.add("fep.tcp.server.enabled") { "true" }
            registry.add("fep.tcp.server.name") { "stateless-inbound-e2e-server" }
            registry.add("fep.tcp.server.host") { "127.0.0.1" }
            registry.add("fep.tcp.server.port") { "0" }
            registry.add("fep.tcp.server.reader-idle-timeout") { "0s" }

            registry.add("fep.eai.jms.inbound.enabled") { "true" }
            registry.add("fep.eai.jms.inbound.mode") { "STATELESS" }
            registry.add("fep.eai.jms.inbound.listener-concurrency") { "2-2" }
            registry.add("fep.eai.jms.inbound.stateless.receiver-threads") { "2" }
            registry.add("fep.eai.jms.inbound.stateless.sender-threads") { "2" }
        }
    }
}
