package com.modern.fep.txlog

import com.modern.fep.eai.jms.FepEaiJmsProperties
import com.modern.fep.eai.jms.inbound.FepInboundEaiJmsProperties
import com.modern.fep.tcp.client.FepTcpClient
import com.modern.fep.tcp.client.FepTcpClientConfig
import com.modern.fep.tcp.client.HeartbeatConfig
import com.modern.fep.tcp.client.MockExternalInstitutionServer
import com.modern.fep.tcp.client.NettyPersistentTcpClient
import com.modern.fep.tcp.protocol.FixedLengthTelegramLayout
import com.modern.fep.tcp.server.FepTcpServer
import jakarta.jms.BytesMessage
import jakarta.jms.ConnectionFactory
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.jms.core.JmsTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeUnit
import kotlin.time.Duration.Companion.seconds

@SpringBootTest
class FepTxLogIntegrationTest {

    @Autowired
    private lateinit var connectionFactory: ConnectionFactory

    @Autowired
    private lateinit var tcpClient: FepTcpClient

    @Autowired
    private lateinit var tcpServer: FepTcpServer

    @Autowired
    private lateinit var txLogPublisher: AsyncJmsTxLogPublisher

    @Test
    fun `당발 및 타발 EUC-KR 고정길이 거래가 원문 바이트 무손실과 TTL 메타데이터로 FEP_TX_LOG_ORIG_Q에 비동기 적재된다`() {
        runBlocking {
            tcpClient.awaitConnected(5.seconds)

            val jms = JmsTemplate(connectionFactory).apply { receiveTimeout = 3_000L }
            drainQueue(jms, FepTxLogProperties.DEFAULT_LOG_QUEUE)

            // 1) 당발(Outbound STATEFUL) EUC-KR 고정길이 전문 거래
            val outboundGuid = "TLOGOUT00001"
            val outboundReqBytes = FixedLengthTelegramLayout.encode(
                guid = outboundGuid,
                interfaceId = "BANK_TRF",
                responseCode = FixedLengthTelegramLayout.CODE_REQUEST,
                customerName = "홍길동",
                amount = 150_000L,
                memo = "당발로그EUCKR",
            )
            val outboundExpectedResBytes = FixedLengthTelegramLayout.buildResponse(
                requestPayload = outboundReqBytes,
                responseCode = FixedLengthTelegramLayout.CODE_SUCCESS,
            )

            jms.send(FepEaiJmsProperties.DEFAULT_REQUEST_QUEUE) { session ->
                session.createBytesMessage().apply {
                    jmsCorrelationID = outboundGuid
                    writeBytes(outboundReqBytes)
                }
            }

            val outboundReply = jms.receiveSelected(
                FepEaiJmsProperties.DEFAULT_RESPONSE_QUEUE,
                "JMSCorrelationID = '$outboundGuid'",
            )
            assertNotNull(outboundReply, "Outbound reply should arrive")
            assertArrayEquals(outboundExpectedResBytes, readBytes(outboundReply as BytesMessage))

            val outLog1 = receiveLogMessage(jms, outboundGuid)
            val outLog2 = receiveLogMessage(jms, outboundGuid)
            val outByDir = listOf(outLog1, outLog2).associateBy { it.getStringProperty(FepTxLogHeaders.DIRECTION) }

            val outReqLog = requireNotNull(outByDir[FepTxLogDirection.OUTBOUND_REQ.name]) {
                "OUTBOUND_REQ log must be published"
            }
            val outResLog = requireNotNull(outByDir[FepTxLogDirection.OUTBOUND_RES.name]) {
                "OUTBOUND_RES log must be published"
            }

            assertArrayEquals(outboundReqBytes, readBytes(outReqLog))
            assertArrayEquals(outboundExpectedResBytes, readBytes(outResLog))
            assertEquals(outboundGuid, outReqLog.getStringProperty(FepTxLogHeaders.GUID))
            assertTrue(outReqLog.jmsExpiration > 0L, "TxLog message must have positive TTL (10m)")
            assertTrue(outReqLog.getLongProperty(FepTxLogHeaders.EVENT_TIME_MS) > 0L)
            assertEquals(outboundReqBytes.size, outReqLog.getIntProperty(FepTxLogHeaders.PAYLOAD_SIZE))
            assertTrue(outResLog.propertyExists(FepTxLogHeaders.ELAPSED_MS))
            assertTrue(outResLog.getLongProperty(FepTxLogHeaders.ELAPSED_MS) >= 0L)

            // 2) 타발(Inbound STATEFUL) EUC-KR 고정길이 전문 거래 + Heartbeat 제외 검증
            val coreScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
            val coreJms = JmsTemplate(connectionFactory).apply { receiveTimeout = 200L }
            val coreWorker = coreScope.launch {
                while (isActive) {
                    val reqMsg = coreJms.receive(FepInboundEaiJmsProperties.DEFAULT_REQUEST_QUEUE) ?: continue
                    val reqPayload = readBytes(reqMsg as BytesMessage)
                    val resPayload = FixedLengthTelegramLayout.buildResponse(
                        requestPayload = reqPayload,
                        responseCode = FixedLengthTelegramLayout.CODE_SUCCESS,
                    )
                    coreJms.send(FepInboundEaiJmsProperties.DEFAULT_RESPONSE_QUEUE) { session ->
                        session.createBytesMessage().apply {
                            jmsCorrelationID = reqMsg.jmsCorrelationID
                            writeBytes(resPayload)
                        }
                    }
                }
            }

            val vanClient = NettyPersistentTcpClient(
                config = FepTcpClientConfig(
                    name = "van-txlog-test",
                    port = tcpServer.boundPort,
                    requestTimeout = 5.seconds,
                    heartbeat = HeartbeatConfig(enabled = false),
                ),
            )

            try {
                vanClient.start()
                vanClient.awaitConnected(3.seconds)
                waitUntil(2_000L) { tcpServer.activeConnectionCount == 1 }

                // PING 전송 -> PONG 처리되지만 거래 로그 큐에는 적재되지 않아야 함
                vanClient.sendFireAndForget("PING".toByteArray(StandardCharsets.US_ASCII))

                val inboundGuid = "TLOGINB00001"
                val inboundReqBytes = FixedLengthTelegramLayout.encode(
                    guid = inboundGuid,
                    interfaceId = "CARD_AUT",
                    responseCode = FixedLengthTelegramLayout.CODE_REQUEST,
                    customerName = "김신한",
                    amount = 29_900L,
                    memo = "타발로그EUCKR",
                )
                val inboundExpectedResBytes = FixedLengthTelegramLayout.buildResponse(
                    requestPayload = inboundReqBytes,
                    responseCode = FixedLengthTelegramLayout.CODE_SUCCESS,
                )

                val inboundRes = vanClient.send(inboundReqBytes)
                assertArrayEquals(inboundExpectedResBytes, inboundRes)

                val inLog1 = receiveLogMessage(jms, inboundGuid)
                val inLog2 = receiveLogMessage(jms, inboundGuid)
                val inByDir = listOf(inLog1, inLog2).associateBy { it.getStringProperty(FepTxLogHeaders.DIRECTION) }

                val inReqLog = requireNotNull(inByDir[FepTxLogDirection.INBOUND_REQ.name]) {
                    "INBOUND_REQ log must be published"
                }
                val inResLog = requireNotNull(inByDir[FepTxLogDirection.INBOUND_RES.name]) {
                    "INBOUND_RES log must be published"
                }

                assertArrayEquals(inboundReqBytes, readBytes(inReqLog))
                assertArrayEquals(inboundExpectedResBytes, readBytes(inResLog))
                assertNotNull(inReqLog.getStringProperty(FepTxLogHeaders.CHANNEL_ID))
                assertTrue(inResLog.propertyExists(FepTxLogHeaders.ELAPSED_MS))
                assertTrue(inResLog.getLongProperty(FepTxLogHeaders.ELAPSED_MS) >= 0L)

                // Heartbeat(PING)가 로그 큐에 섞이지 않았는지 확인
                val extraJms = JmsTemplate(connectionFactory).apply { receiveTimeout = 200L }
                val unexpected = extraJms.receive(FepTxLogProperties.DEFAULT_LOG_QUEUE)
                assertEquals(null, unexpected, "Heartbeat frames must not be logged to txlog queue")
                assertTrue(txLogPublisher.publishedCount >= 4L)
                assertEquals(0L, txLogPublisher.failedCount)
            } finally {
                coreWorker.cancel()
                coreScope.cancel()
                vanClient.stop()
            }
        }
    }

    private fun receiveLogMessage(jms: JmsTemplate, guid: String): BytesMessage {
        val msg = jms.receiveSelected(
            FepTxLogProperties.DEFAULT_LOG_QUEUE,
            "JMSCorrelationID = '$guid'",
        )
        assertNotNull(msg, "Expected txlog message for guid=$guid")
        assertTrue(msg is BytesMessage, "TxLog message must be BytesMessage (raw bytes)")
        return msg as BytesMessage
    }

    private fun drainQueue(jms: JmsTemplate, queue: String) {
        val drainTemplate = JmsTemplate(jms.connectionFactory!!).apply { receiveTimeout = 100L }
        while (drainTemplate.receive(queue) != null) {
            // discard previous messages
        }
    }

    private fun readBytes(message: BytesMessage): ByteArray {
        val len = message.bodyLength.toInt()
        return if (len <= 0) ByteArray(0) else ByteArray(len).also { message.readBytes(it) }
    }

    private suspend fun waitUntil(timeoutMs: Long, predicate: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
        while (System.nanoTime() < deadline) {
            if (predicate()) return
            delay(20)
        }
        assertTrue(predicate(), "Condition not satisfied within ${timeoutMs}ms")
    }

    companion object {
        private lateinit var mockExternalServer: MockExternalInstitutionServer

        @JvmStatic
        @BeforeAll
        fun startMockExternalServer() {
            mockExternalServer = MockExternalInstitutionServer { ctx, msg ->
                val reply = FixedLengthTelegramLayout.buildResponse(
                    requestPayload = msg,
                    responseCode = FixedLengthTelegramLayout.CODE_SUCCESS,
                )
                ctx.writeAndFlush(reply)
            }
            mockExternalServer.start()
        }

        @JvmStatic
        @AfterAll
        fun stopMockExternalServer() {
            if (::mockExternalServer.isInitialized) {
                mockExternalServer.close()
            }
        }

        @JvmStatic
        @DynamicPropertySource
        fun registerProperties(registry: DynamicPropertyRegistry) {
            registry.add("fep.tcp.client.enabled") { "true" }
            registry.add("fep.tcp.client.name") { "txlog-e2e-client" }
            registry.add("fep.tcp.client.host") { "127.0.0.1" }
            registry.add("fep.tcp.client.port") { mockExternalServer.boundPort }
            registry.add("fep.tcp.client.heartbeat.enabled") { "false" }

            registry.add("fep.eai.jms.enabled") { "true" }
            registry.add("fep.eai.jms.mode") { "STATEFUL" }

            registry.add("fep.tcp.server.enabled") { "true" }
            registry.add("fep.tcp.server.name") { "txlog-e2e-server" }
            registry.add("fep.tcp.server.host") { "127.0.0.1" }
            registry.add("fep.tcp.server.port") { "0" }
            registry.add("fep.tcp.server.reader-idle-timeout") { "0s" }

            registry.add("fep.eai.jms.inbound.enabled") { "true" }
            registry.add("fep.eai.jms.inbound.mode") { "STATEFUL" }
            registry.add("fep.eai.jms.inbound.request-timeout") { "5s" }

            registry.add("fep.txlog.enabled") { "true" }
            registry.add("fep.txlog.queue") { FepTxLogProperties.DEFAULT_LOG_QUEUE }
            registry.add("fep.txlog.message-ttl") { "10m" }
        }
    }
}
