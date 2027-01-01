package com.modern.fep.txlog

import com.modern.fep.tcp.protocol.FixedLengthTelegramLayout
import jakarta.jms.BytesMessage
import jakarta.jms.DeliveryMode
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.apache.activemq.artemis.api.core.SimpleString
import org.apache.activemq.artemis.core.config.impl.ConfigurationImpl
import org.apache.activemq.artemis.core.server.embedded.EmbeddedActiveMQ
import org.apache.activemq.artemis.core.settings.impl.AddressFullMessagePolicy
import org.apache.activemq.artemis.core.settings.impl.AddressSettings
import org.apache.activemq.artemis.jms.client.ActiveMQConnectionFactory
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.jms.core.JmsTemplate
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit

/**
 * Step 2 — ActiveMQ Artemis Non-Exclusive Divert 및 오버플로우 DROP 격리 정책 검증 테스트.
 *
 * 실제 운영/홈서버 배포용 설정 파일(`infra/artemis/fep-txlog-divert.properties`)을
 * Embedded ActiveMQ Artemis 브로커에 직접 로드해 아래 3가지를 실증한다:
 * 1. 설정 파일 문법 오류 없음 + EUC-KR 원문 바이트/헤더/TTL의 무손실 Non-Exclusive 복제
 * 2. 복제 큐(`FEP.TX.LOG.MIRROR.Q`) 포화 시 초과분만 DROP되고 원본 큐(`FEP.TX.LOG.ORIG.Q`)와 FEP 발행기는 무영향
 * 3. `expiryAddress=` 설정으로 만료된 메시지가 `ExpiryQueue`에 적체되지 않고 즉시 폐기됨
 */
class ArtemisTxLogDivertIntegrationTest {

    private val divertPropertiesPath: Path = Path.of("infra", "artemis", "fep-txlog-divert.properties")

    @Test
    fun `실제 fep-txlog-divert_properties가 오류 없이 로드되고 ORIG에서 MIRROR로 EUC-KR 원문이 무손실 복제된다`() {
        runBlocking {
            assertTrue(Files.exists(divertPropertiesPath), "Missing $divertPropertiesPath")

            val serverId = 101
            val broker = startEmbeddedArtemis(serverId = serverId)
            val connectionFactory = ActiveMQConnectionFactory("vm://$serverId")
            val txLogTemplate = JmsTemplate(connectionFactory).apply {
                isExplicitQosEnabled = true
                deliveryMode = DeliveryMode.NON_PERSISTENT
                timeToLive = TimeUnit.MINUTES.toMillis(10)
            }
            val publisher = AsyncJmsTxLogPublisher(
                queue = FepTxLogProperties.DEFAULT_LOG_QUEUE,
                jmsTemplate = txLogTemplate,
                bufferCapacity = 64,
                workerThreads = 1,
            )

            try {
                // properties 적용 상태 JSON에 에러가 없어야 한다.
                val statusJson = broker.activeMQServer.configuration.status
                assertFalse(
                    statusJson.contains("\"errors\":[{"),
                    "Artemis broker properties reported parse/apply errors: $statusJson",
                )

                val rawEucKrBytes = FixedLengthTelegramLayout.encode(
                    guid = "DIVERT000001",
                    interfaceId = "CARD_AUT",
                    responseCode = FixedLengthTelegramLayout.CODE_SUCCESS,
                    customerName = "홍길동",
                    amount = 77_000L,
                    memo = "디버트원문보존테스트",
                )

                assertTrue(
                    publisher.publish(
                        FepTxLogEvent(
                            direction = FepTxLogDirection.OUTBOUND_RES,
                            payload = rawEucKrBytes,
                            guid = "DIVERT000001",
                            channelId = "ch-divert-01",
                            eventTimeMs = 1_700_000_000_123L,
                            elapsedMs = 18L,
                        ),
                    ),
                )
                waitUntil(2_000L) { publisher.publishedCount == 1L }

                val consumerTemplate = JmsTemplate(connectionFactory).apply { receiveTimeout = 2_000L }
                val origMsg = consumerTemplate.receive(FepTxLogProperties.DEFAULT_LOG_QUEUE)
                val mirrorMsg = consumerTemplate.receive(MIRROR_LOG_QUEUE)

                assertNotNull(origMsg, "Original queue must retain the message (non-exclusive divert)")
                assertNotNull(mirrorMsg, "Mirror queue must receive a cloned copy via divert")
                assertTrue(origMsg is BytesMessage)
                assertTrue(mirrorMsg is BytesMessage)

                val origBytes = readBytes(origMsg as BytesMessage)
                val mirrorBytes = readBytes(mirrorMsg as BytesMessage)

                assertArrayEquals(rawEucKrBytes, origBytes)
                assertArrayEquals(rawEucKrBytes, mirrorBytes)

                assertEquals("DIVERT000001", mirrorMsg.jmsCorrelationID)
                assertEquals(FepTxLogDirection.OUTBOUND_RES.name, mirrorMsg.getStringProperty(FepTxLogHeaders.DIRECTION))
                assertEquals("DIVERT000001", mirrorMsg.getStringProperty(FepTxLogHeaders.GUID))
                assertEquals("ch-divert-01", mirrorMsg.getStringProperty(FepTxLogHeaders.CHANNEL_ID))
                assertEquals(1_700_000_000_123L, mirrorMsg.getLongProperty(FepTxLogHeaders.EVENT_TIME_MS))
                assertEquals(18L, mirrorMsg.getLongProperty(FepTxLogHeaders.ELAPSED_MS))
                assertEquals(rawEucKrBytes.size, mirrorMsg.getIntProperty(FepTxLogHeaders.PAYLOAD_SIZE))
                assertTrue(mirrorMsg.jmsExpiration > 0L, "Mirrored log message should preserve 10m TTL")
            } finally {
                publisher.close()
                connectionFactory.close()
                broker.stop()
            }
        }
    }

    @Test
    fun `복제 큐가 상한에 도달해 DROP되어도 원본 큐와 FEP 발행기는 블로킹이나 유실 없이 100프로 수신한다`() {
        runBlocking {
            val serverId = 102
            val mirrorCap = 5L
            val totalSent = 30

            val broker = startEmbeddedArtemis(serverId = serverId) { config ->
                // 테스트용으로 복제 큐의 상한만 5건으로 낮춰 포화 상황을 즉시 유도한다.
                config.addAddressSetting(
                    MIRROR_LOG_QUEUE,
                    AddressSettings().apply {
                        addressFullMessagePolicy = AddressFullMessagePolicy.DROP
                        maxSizeMessages = mirrorCap
                        maxSizeBytes = -1L
                        expiryAddress = SimpleString.of("")
                        deadLetterAddress = SimpleString.of("")
                    },
                )
            }

            val connectionFactory = ActiveMQConnectionFactory("vm://$serverId")
            val producerTemplate = JmsTemplate(connectionFactory).apply {
                isExplicitQosEnabled = true
                deliveryMode = DeliveryMode.NON_PERSISTENT
                timeToLive = TimeUnit.MINUTES.toMillis(10)
            }

            try {
                // 컨슈머가 전혀 없는 상태에서 30건 연속 발행 -> 블로킹/예외 없이 즉시 완료되어야 함
                val startedAt = System.nanoTime()
                repeat(totalSent) { idx ->
                    val guid = "DROP000000${idx.toString().padStart(2, '0')}"
                    val payload = FixedLengthTelegramLayout.encode(
                        guid = guid,
                        interfaceId = "BANK_TRF",
                        responseCode = FixedLengthTelegramLayout.CODE_SUCCESS,
                        customerName = "김신한",
                        amount = 10_000L + idx,
                        memo = "오버플로우격리#$idx",
                    )
                    producerTemplate.send(FepTxLogProperties.DEFAULT_LOG_QUEUE) { session ->
                        session.createBytesMessage().apply {
                            jmsCorrelationID = guid
                            setStringProperty(FepTxLogHeaders.DIRECTION, FepTxLogDirection.OUTBOUND_REQ.name)
                            setStringProperty(FepTxLogHeaders.GUID, guid)
                            writeBytes(payload)
                        }
                    }
                }
                val publishElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt)
                assertTrue(publishElapsedMs < 3_000L, "Producer must not be blocked when mirror queue is full")

                val origQueue = broker.activeMQServer.locateQueue(FepTxLogProperties.DEFAULT_LOG_QUEUE)
                val mirrorQueue = broker.activeMQServer.locateQueue(MIRROR_LOG_QUEUE)
                assertNotNull(origQueue)
                assertNotNull(mirrorQueue)

                // 원본 큐는 30건 100% 보존, 복제 큐는 상한(5건) 이하로 제한(초과분 DROP)
                assertEquals(totalSent.toLong(), origQueue.messageCount, "Original queue must retain all $totalSent messages")
                assertTrue(
                    mirrorQueue.messageCount <= mirrorCap,
                    "Mirror queue must drop overflow beyond cap=$mirrorCap, actual=${mirrorQueue.messageCount}",
                )
                assertTrue(
                    mirrorQueue.messageCount > 0L,
                    "Mirror queue should still retain initial messages up to cap",
                )
            } finally {
                connectionFactory.close()
                broker.stop()
            }
        }
    }

    @Test
    fun `expiryAddress 비활성화 정책에 따라 TTL 만료 메시지는 ExpiryQueue에 쌓이지 않고 즉시 폐기된다`() {
        runBlocking {
            val serverId = 103
            val broker = startEmbeddedArtemis(serverId = serverId) { config ->
                config.messageExpiryScanPeriod = 100L
            }
            val connectionFactory = ActiveMQConnectionFactory("vm://$serverId")
            val shortTtlTemplate = JmsTemplate(connectionFactory).apply {
                isExplicitQosEnabled = true
                deliveryMode = DeliveryMode.NON_PERSISTENT
                timeToLive = 150L
            }

            try {
                shortTtlTemplate.send(FepTxLogProperties.DEFAULT_LOG_QUEUE) { session ->
                    session.createBytesMessage().apply {
                        jmsCorrelationID = "EXPIRE000001"
                        writeBytes("EXPIRE000001BODY".toByteArray())
                    }
                }

                // 만료 스캔 주기(100ms) + TTL(150ms) 경과 대기
                val origQueue = broker.activeMQServer.locateQueue(FepTxLogProperties.DEFAULT_LOG_QUEUE)
                val mirrorQueue = broker.activeMQServer.locateQueue(MIRROR_LOG_QUEUE)
                waitUntil(3_000L) { origQueue.messageCount == 0L && mirrorQueue.messageCount == 0L }

                val expiryQueue = broker.activeMQServer.locateQueue("ExpiryQueue")
                val expiryCount = expiryQueue?.messageCount ?: 0L
                assertEquals(0L, expiryCount, "Expired txlog messages must be discarded instead of piling up in ExpiryQueue")

                val consumerTemplate = JmsTemplate(connectionFactory).apply { receiveTimeout = 150L }
                assertNull(consumerTemplate.receive(MIRROR_LOG_QUEUE))
            } finally {
                connectionFactory.close()
                broker.stop()
            }
        }
    }

    private fun startEmbeddedArtemis(
        serverId: Int,
        customizer: (ConfigurationImpl) -> Unit = {},
    ): EmbeddedActiveMQ {
        val config = ConfigurationImpl().apply {
            isPersistenceEnabled = false
            isSecurityEnabled = false
            isJMXManagementEnabled = false
            addAcceptorConfiguration("in-vm", "vm://$serverId")
        }
        config.parseProperties(divertPropertiesPath.toAbsolutePath().toString())
        customizer(config)

        return EmbeddedActiveMQ().apply {
            setConfiguration(config)
            start()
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
            delay(25)
        }
        assertTrue(predicate(), "Condition not satisfied within ${timeoutMs}ms")
    }

    companion object {
        private const val MIRROR_LOG_QUEUE = "FEP.TX.LOG.MIRROR.Q"
    }
}
