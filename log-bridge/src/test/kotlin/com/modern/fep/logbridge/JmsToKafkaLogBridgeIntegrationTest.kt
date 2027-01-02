package com.modern.fep.logbridge

import jakarta.jms.ConnectionFactory
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.StringDeserializer
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.jms.core.JmsTemplate
import org.springframework.kafka.core.DefaultKafkaConsumerFactory
import org.springframework.kafka.core.ProducerFactory
import org.springframework.kafka.test.EmbeddedKafkaBroker
import org.springframework.kafka.test.context.EmbeddedKafka
import org.springframework.kafka.test.utils.KafkaTestUtils
import tools.jackson.databind.ObjectMapper
import java.nio.charset.Charset
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.Base64

@SpringBootTest(
    properties = [
        "spring.artemis.mode=embedded",
        "spring.artemis.embedded.persistent=false",
        "spring.artemis.embedded.queues=FEP.TX.LOG.MIRROR.Q",
        "spring.kafka.bootstrap-servers=\${spring.embedded.kafka.brokers}",
        "fep.logbridge.enabled=true",
        "fep.logbridge.source-queue=FEP.TX.LOG.MIRROR.Q",
        "fep.logbridge.target-topic=fep-tx-raw",
        "fep.logbridge.listener-concurrency=1-1",
    ],
)
@EmbeddedKafka(
    partitions = 1,
    topics = ["fep-tx-raw"],
    brokerProperties = [
        "message.max.bytes=10485760",
        "max.message.bytes=10485760",
    ],
)
class JmsToKafkaLogBridgeIntegrationTest {

    @Autowired
    private lateinit var connectionFactory: ConnectionFactory

    @Autowired
    private lateinit var embeddedKafkaBroker: EmbeddedKafkaBroker

    @Autowired
    private lateinit var producerFactory: ProducerFactory<String, ByteArray>

    @Autowired
    private lateinit var objectMapper: ObjectMapper

    @Autowired
    private lateinit var bridge: JmsToKafkaLogBridge

    @Test
    fun `Artemis 복제 큐 메시지가 ZSTD 압축 JSONEachRow Envelope로 변환되어 Kafka fep-tx-raw에 원문 무손실 발행된다`() {
        // 1) Kafka Producer ZSTD 압축 설정 확인
        assertEquals(
            "zstd",
            producerFactory.configurationProperties[ProducerConfig.COMPRESSION_TYPE_CONFIG],
            "Kafka producer must use zstd compression",
        )

        val consumerProps = KafkaTestUtils.consumerProps(
            embeddedKafkaBroker,
            "log-bridge-test-group",
            true,
        ).apply {
            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
            put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java)
            put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer::class.java)
            put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, 10 * 1024 * 1024)
            put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, 16 * 1024 * 1024)
        }
        val consumer = DefaultKafkaConsumerFactory<String, ByteArray>(consumerProps).createConsumer()
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(consumer, "fep-tx-raw")

        try {
            val jmsTemplate = JmsTemplate(connectionFactory)
            val eucKr = Charset.forName("EUC-KR")

            val guid1 = "20270102160000001OBKFK0000000001"
            val guid2 = "20270102160000002VNKFK0000000002"
            val guid3 = "20270102160000003OBKFK0000000003"

            // 2) 일반 EUC-KR 고정길이 전문 + 128KB 전문 + 4MB 대용량 전문 3건 발행
            val normalRaw = buildFixedEucKrTelegram(
                guid = guid1,
                interfaceId = "BANK_TRF",
                responseCode = "0000",
                customerName = "김신한",
                amount = 123_456L,
                memo = "카프카브릿지E2E",
                eucKr = eucKr,
            )
            val largeMemo = "대용량거래전문테스트_".repeat(6_000) // ~120KB+ EUC-KR payload
            val largeRaw = buildFixedEucKrTelegram(
                guid = guid2,
                interfaceId = "CARD_AUT",
                responseCode = "0000",
                customerName = "홍길동",
                amount = 999_000L,
                memo = largeMemo,
                eucKr = eucKr,
            )
            val fourMbRaw = buildExactSizeFixedEucKrTelegram(
                totalSize = 4 * 1024 * 1024, // 4 MiB -> Base64 Envelope ~5.59 MiB (10MB 상한 검증)
                guid = guid3,
                interfaceId = "BATCH_TX",
                responseCode = "0000",
                customerName = "최지우",
                amount = 50_000_000L,
                eucKr = eucKr,
            )

            publishMirrorJms(jmsTemplate, guid1, "OUTBOUND_RES", "ch-a1", 1_700_000_001_000L, 25L, normalRaw)
            publishMirrorJms(jmsTemplate, guid2, "INBOUND_RES", "ch-b2", 1_700_000_002_000L, 42L, largeRaw)
            publishMirrorJms(jmsTemplate, guid3, "OUTBOUND_RES", "ch-c3", 1_700_000_003_000L, 180L, fourMbRaw)

            val records = mutableMapOf<String, ByteArray>()
            val deadline = System.currentTimeMillis() + 15_000L
            while (records.size < 3 && System.currentTimeMillis() < deadline) {
                val polled = consumer.poll(Duration.ofMillis(200))
                for (rec in polled) {
                    records[rec.key()] = rec.value()
                }
            }

            assertEquals(3, records.size, "Expected 3 records in Kafka topic fep-tx-raw")

            // 일반 전문 검증
            val normalJson = records[guid1]
            assertNotNull(normalJson)
            val normalTree = objectMapper.readTree(normalJson!!)
            assertEquals(guid1, normalTree["guid"].asString())
            assertEquals("BANK_TRF", normalTree["interface_id"].asString())
            assertEquals("0000", normalTree["response_code"].asString())
            assertEquals("OUTBOUND_RES", normalTree["direction"].asString())
            assertEquals("ch-a1", normalTree["channel_id"].asString())
            assertEquals(1_700_000_001_000L, normalTree["event_time_ms"].asLong())
            assertEquals(25L, normalTree["elapsed_ms"].asLong())
            assertEquals(normalRaw.size, normalTree["payload_size"].asInt())
            assertArrayEquals(normalRaw, Base64.getDecoder().decode(normalTree["raw_payload_b64"].asString()))

            // 128KB 대용량 전문 검증 (ZSTD 압축 송수신 + 바이트 완전 일치)
            val largeJson = records[guid2]
            assertNotNull(largeJson)
            val largeTree = objectMapper.readTree(largeJson!!)
            assertEquals(guid2, largeTree["guid"].asString())
            assertEquals("CARD_AUT", largeTree["interface_id"].asString())
            assertEquals(largeRaw.size, largeTree["payload_size"].asInt())
            assertTrue(largeRaw.size > 100_000, "Large payload should exceed 100KB")
            assertArrayEquals(largeRaw, Base64.getDecoder().decode(largeTree["raw_payload_b64"].asString()))

            // 4MB 대용량 표준전문 검증 (Base64 ~5.59MB -> ZSTD 10MB 상한 통과 + 바이트 완전 일치)
            val fourMbJson = records[guid3]
            assertNotNull(fourMbJson)
            val fourMbTree = objectMapper.readTree(fourMbJson!!)
            assertEquals(guid3, fourMbTree["guid"].asString())
            assertEquals("BATCH_TX", fourMbTree["interface_id"].asString())
            assertEquals("0000", fourMbTree["response_code"].asString())
            assertEquals(4 * 1024 * 1024, fourMbTree["payload_size"].asInt())
            val restoredFourMb = Base64.getDecoder().decode(fourMbTree["raw_payload_b64"].asString())
            assertArrayEquals(fourMbRaw, restoredFourMb)

            assertTrue(bridge.forwardedCount >= 3L)
            assertEquals(0L, bridge.failedCount)
        } finally {
            consumer.close()
        }
    }

    private fun publishMirrorJms(
        jmsTemplate: JmsTemplate,
        guid: String,
        direction: String,
        channelId: String,
        eventTimeMs: Long,
        elapsedMs: Long,
        payload: ByteArray,
    ) {
        jmsTemplate.send("FEP.TX.LOG.MIRROR.Q") { session ->
            session.createBytesMessage().apply {
                jmsCorrelationID = guid
                setStringProperty(TxLogEnvelopeMapper.HEADER_GUID, guid)
                setStringProperty(TxLogEnvelopeMapper.HEADER_DIRECTION, direction)
                setStringProperty(TxLogEnvelopeMapper.HEADER_CHANNEL_ID, channelId)
                setLongProperty(TxLogEnvelopeMapper.HEADER_EVENT_TIME_MS, eventTimeMs)
                setLongProperty(TxLogEnvelopeMapper.HEADER_ELAPSED_MS, elapsedMs)
                writeBytes(payload)
            }
        }
    }

    private fun buildFixedEucKrTelegram(
        guid: String,
        interfaceId: String,
        responseCode: String,
        customerName: String,
        amount: Long,
        memo: String,
        eucKr: Charset,
    ): ByteArray {
        val memoBytes = memo.toByteArray(eucKr)
        val totalSize = 84 + memoBytes.size
        val result = ByteArray(totalSize) { 0x20 }
        totalSize.toString().padStart(8, '0').toByteArray(StandardCharsets.US_ASCII).copyInto(result, 0)
        guid.toByteArray(StandardCharsets.US_ASCII).copyInto(result, 8)
        interfaceId.toByteArray(StandardCharsets.US_ASCII).copyInto(result, 40)
        responseCode.toByteArray(StandardCharsets.US_ASCII).copyInto(result, 48)
        customerName.toByteArray(eucKr).copyInto(result, 52)
        amount.toString().padStart(12, '0').toByteArray(StandardCharsets.US_ASCII).copyInto(result, 72)
        memoBytes.copyInto(result, 84)
        return result
    }

    private fun buildExactSizeFixedEucKrTelegram(
        totalSize: Int,
        guid: String,
        interfaceId: String,
        responseCode: String,
        customerName: String,
        amount: Long,
        eucKr: Charset,
    ): ByteArray {
        val result = ByteArray(totalSize) { 0x20 }
        totalSize.toString().padStart(8, '0').toByteArray(StandardCharsets.US_ASCII).copyInto(result, 0)
        guid.toByteArray(StandardCharsets.US_ASCII).copyInto(result, 8)
        interfaceId.toByteArray(StandardCharsets.US_ASCII).copyInto(result, 40)
        responseCode.toByteArray(StandardCharsets.US_ASCII).copyInto(result, 48)
        customerName.toByteArray(eucKr).copyInto(result, 52)
        amount.toString().padStart(12, '0').toByteArray(StandardCharsets.US_ASCII).copyInto(result, 72)

        val pattern = "대용량정산내역행_0123456789ABCDEF|".toByteArray(eucKr)
        var cursor = 84
        while (cursor < totalSize) {
            val copyLen = minOf(pattern.size, totalSize - cursor)
            pattern.copyInto(result, cursor, 0, copyLen)
            cursor += copyLen
        }
        return result
    }
}
