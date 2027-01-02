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
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Import
import org.springframework.jms.core.JmsTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeUnit
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

@SpringBootTest
@Import(StatefulInboundBridgeIntegrationTest.TimeoutFactoryTestConfig::class)
class StatefulInboundBridgeIntegrationTest {

    @TestConfiguration
    class TimeoutFactoryTestConfig {
        @Bean
        fun inboundTimeoutResponseFactory(): InboundTimeoutResponseFactory =
            InboundTimeoutResponseFactory { _, correlationId ->
                val raw = "${correlationId}TIMEOUT_DECLINE"
                val total = (8 + raw.length).toString().padStart(8, '0')
                (total + raw).toByteArray(StandardCharsets.US_ASCII)
            }
    }

    @Autowired
    private lateinit var tcpServer: FepTcpServer

    @Autowired
    private lateinit var bridge: StatefulInboundTcpToJmsBridge

    @Autowired
    private lateinit var connectionFactory: ConnectionFactory

    @Autowired
    private lateinit var messageCodec: JmsMessageCodec

    @Test
    fun `STATEFUL 타발 모드에서 정상 승인 응답 매칭과 내부 지연 시 자동 타임아웃 거절 회신이 동작한다`() = runBlocking {
        val coreScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
        val coreJms = JmsTemplate(connectionFactory).apply { receiveTimeout = 200L }

        // Mock 내부 승인계: SLOW는 무응답(타임아웃 유도), 일반 요청은 FEP_SOURCE_CHANNEL_ID 없이도 CorrelationID로 회신
        val coreWorker = coreScope.launch {
            while (isActive) {
                val reqMsg = coreJms.receive(FepInboundEaiJmsProperties.DEFAULT_REQUEST_QUEUE) ?: continue
                assertTrue(reqMsg.jmsExpiration > 0L, "Expected positive JMSExpiration (message TTL) on inbound request")
                val correlationId = reqMsg.jmsCorrelationID
                val reqText = String(messageCodec.extractPayload(reqMsg), StandardCharsets.US_ASCII)
                val txId = reqText.substring(8, 40)
                val body = reqText.substring(40)

                if (body.startsWith("SLOW")) {
                    continue
                }

                val responseBytes = framedMsg(txId, "CORE_OK:$body")
                coreJms.send(FepInboundEaiJmsProperties.DEFAULT_RESPONSE_QUEUE) { session ->
                    session.createBytesMessage().apply {
                        jmsCorrelationID = correlationId
                        writeBytes(responseBytes)
                    }
                }
            }
        }

        val vanClient = NettyPersistentTcpClient(
            config = FepTcpClientConfig(
                name = "van-stateful",
                port = tcpServer.boundPort,
                requestTimeout = 5.seconds,
                heartbeat = HeartbeatConfig(enabled = false),
            ),
        )

        try {
            vanClient.start()
            vanClient.awaitConnected(3.seconds)
            waitUntil(timeoutMs = 2000) { tcpServer.activeConnectionCount == 1 }

            // 1) 정상 승인 요청 -> 내부 승인계 응답 매칭 후 원 VAN 소켓으로 회신
            val okGuid = guid32("SF", 1001)
            val normalRes = vanClient.send(framedMsg(okGuid, "AUTH_10000"))
            assertEquals(String(framedMsg(okGuid, "CORE_OK:AUTH_10000"), StandardCharsets.US_ASCII), String(normalRes, StandardCharsets.US_ASCII))

            // 2) 내부 승인계 무응답(지연) -> FEP가 350ms 후 타임아웃 감지하여 VAN으로 TIMEOUT_DECLINE 자동 회신
            val beforeTimeouts = bridge.timeoutCount
            val slowGuid = guid32("SF", 1002)
            val timeoutRes = vanClient.send(framedMsg(slowGuid, "SLOW_AUTH"))
            assertEquals(String(framedMsg(slowGuid, "TIMEOUT_DECLINE"), StandardCharsets.US_ASCII), String(timeoutRes, StandardCharsets.US_ASCII))

            waitUntil(timeoutMs = 2000) {
                bridge.timeoutCount >= beforeTimeouts + 1 && bridge.pendingRequestCount == 0
            }
            assertTrue(bridge.completedCount >= 1)
        } finally {
            coreWorker.cancel()
            coreScope.cancel()
            vanClient.stop()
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

    companion object {
        @JvmStatic
        @DynamicPropertySource
        fun registerProperties(registry: DynamicPropertyRegistry) {
            registry.add("fep.tcp.server.enabled") { "true" }
            registry.add("fep.tcp.server.name") { "stateful-inbound-e2e-server" }
            registry.add("fep.tcp.server.host") { "127.0.0.1" }
            registry.add("fep.tcp.server.port") { "0" }
            registry.add("fep.tcp.server.reader-idle-timeout") { "0s" }

            registry.add("fep.eai.jms.inbound.enabled") { "true" }
            registry.add("fep.eai.jms.inbound.mode") { "STATEFUL" }
            registry.add("fep.eai.jms.inbound.listener-concurrency") { "2-2" }
            registry.add("fep.eai.jms.inbound.request-timeout") { "350ms" }
        }
    }
}
