package com.modern.fep.txlog

import com.modern.fep.tcp.protocol.FixedLengthTelegramLayout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.w3c.dom.Element
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import javax.xml.parsers.DocumentBuilderFactory

/**
 * Step 4 — ClickHouse 경량 튜닝 XML 및 Kafka -> MV -> MergeTree DDL 정합성 가드 테스트.
 *
 * Kotlin `FixedLengthTelegramLayout` 바이트 오프셋과 ClickHouse SQL `substring` 오프셋(1-indexed)이
 * 영구적으로 일치하고, 16GB 홈서버 경량 메모리·시스템로그 비활성화 제약이 깨지지 않도록 강제한다.
 */
class ClickHouseHotSchemaGuardTest {

    private val lightweightXmlPath: Path = Path.of("infra", "clickhouse", "config.d", "homeserver-lightweight.xml")
    private val initSqlPath: Path = Path.of("infra", "clickhouse", "initdb", "01_fep_tx_logs.sql")
    private val verifyScriptPath: Path = Path.of("scripts", "verify-clickhouse-hot.sh")

    @Test
    fun `ClickHouse 경량 튜닝 XML이 유효하며 16GB 홈서버 제약(mark_cache 256MB 이하 및 내부 로그 비활성화)을 준수한다`() {
        assertTrue(Files.exists(lightweightXmlPath), "Missing $lightweightXmlPath")

        val doc = DocumentBuilderFactory.newInstance()
            .newDocumentBuilder()
            .parse(lightweightXmlPath.toFile())
        doc.documentElement.normalize()
        assertEquals("clickhouse", doc.documentElement.tagName)

        val markCacheBytes = doc.getElementsByTagName("mark_cache_size").item(0).textContent.trim().toLong()
        assertTrue(
            markCacheBytes in 1L..(256L * 1024 * 1024),
            "mark_cache_size must be <= 256MB for 16GB homeserver, actual=$markCacheBytes",
        )

        val maxServerMemory = doc.getElementsByTagName("max_server_memory_usage").item(0).textContent.trim().toLong()
        assertTrue(
            maxServerMemory <= 1_536L * 1024 * 1024,
            "max_server_memory_usage must stay within 1.5GB container budget, actual=$maxServerMemory",
        )

        val bgPoolSize = doc.getElementsByTagName("background_pool_size").item(0).textContent.trim().toInt()
        val mutationFreeEntries = doc.getElementsByTagName("number_of_free_entries_in_pool_to_execute_mutation")
            .item(0).textContent.trim().toInt()
        assertTrue(
            mutationFreeEntries < bgPoolSize * 2,
            "number_of_free_entries_in_pool_to_execute_mutation ($mutationFreeEntries) must be < background_pool_size*2 (${bgPoolSize * 2})",
        )

        val disabledLogs = listOf("trace_log", "metric_log", "asynchronous_metric_log", "query_thread_log")
        for (tag in disabledLogs) {
            val node = doc.getElementsByTagName(tag).item(0) as? Element
            assertTrue(node != null, "Expected <$tag remove=\"1\"/> in $lightweightXmlPath")
            assertEquals("1", node!!.getAttribute("remove"), "<$tag> must set remove=\"1\"")
        }

        val kafkaMsgMaxBytes = doc.getElementsByTagName("message_max_bytes").item(0).textContent.trim().toLong()
        val kafkaFetchMaxBytes = doc.getElementsByTagName("fetch_message_max_bytes").item(0).textContent.trim().toLong()
        assertTrue(
            kafkaMsgMaxBytes >= 10L * 1024 * 1024,
            "ClickHouse <kafka><message_max_bytes> must be >= 10MB for large telegrams, actual=$kafkaMsgMaxBytes",
        )
        assertTrue(
            kafkaFetchMaxBytes >= 10L * 1024 * 1024,
            "ClickHouse <kafka><fetch_message_max_bytes> must be >= 10MB for large telegrams, actual=$kafkaFetchMaxBytes",
        )
    }

    @Test
    fun `ClickHouse DDL의 Kafka 엔진과 EUC-KR 바이트 오프셋 슬라이싱이 FixedLengthTelegramLayout 규격과 정확히 일치한다`() {
        assertTrue(Files.exists(initSqlPath), "Missing $initSqlPath")
        val sql = Files.readString(initSqlPath, StandardCharsets.UTF_8)

        // Kafka 엔진 + JSONEachRow + tryBase64Decode 자동 적재 확인
        assertTrue(sql.contains("ENGINE = Kafka"), "DDL must use ClickHouse Kafka table engine")
        assertTrue(sql.contains("kafka_topic_list = 'fep-tx-raw'"), "DDL must consume fep-tx-raw")
        assertTrue(sql.contains("kafka_format = 'JSONEachRow'"), "DDL must use JSONEachRow")
        assertTrue(sql.contains("tryBase64Decode(raw_payload_b64)"), "MV must decode raw_payload_b64 into raw bytes")
        assertTrue(sql.contains("ENGINE = MergeTree"), "Target hot table must use MergeTree")
        assertTrue(
            sql.contains("kafka_max_block_size = 256"),
            "Kafka engine should bound kafka_max_block_size to 256 to avoid RAM spikes on 4MB+ telegrams",
        )

        // ClickHouse substring은 1-indexed 바이트 기준 -> Kotlin 0-indexed 오프셋 + 1과 정확히 일치해야 함
        val chCustomerStart = FixedLengthTelegramLayout.CUSTOMER_NAME_OFFSET + 1
        val chCustomerLen = FixedLengthTelegramLayout.CUSTOMER_NAME_LENGTH
        val chAmountStart = FixedLengthTelegramLayout.AMOUNT_OFFSET + 1
        val chAmountLen = FixedLengthTelegramLayout.AMOUNT_LENGTH
        val chMemoStart = FixedLengthTelegramLayout.MEMO_OFFSET + 1

        assertTrue(
            sql.contains("substring(raw_payload, $chCustomerStart, $chCustomerLen)"),
            "Expected customer_name byte slice substring(raw_payload, $chCustomerStart, $chCustomerLen)",
        )
        assertTrue(
            sql.contains("substring(raw_payload, $chAmountStart, $chAmountLen)"),
            "Expected amount byte slice substring(raw_payload, $chAmountStart, $chAmountLen)",
        )
        assertTrue(
            sql.contains("substring(raw_payload, $chMemoStart)"),
            "Expected memo byte slice substring(raw_payload, $chMemoStart)",
        )
        assertTrue(
            sql.contains("convertCharset(") && sql.contains("'EUC-KR', 'UTF-8'"),
            "Schema-on-Read view must convert EUC-KR slices to UTF-8 at query time",
        )
        assertTrue(
            sql.contains("AS raw_payload_text"),
            "Schema-on-Read view should expose full decoded telegram as raw_payload_text",
        )
        assertTrue(
            sql.contains("CREATE OR REPLACE VIEW fep_logs.v_tx_log_cold_decoded") &&
                sql.contains("FROM s3(") &&
                sql.contains("http://seaweedfs:8333/warehouse/fep_cold/tx_log_cold-*/data/event_date=*/*.parquet"),
            "ClickHouse DDL must expose on-demand Cold S3 Parquet view fep_logs.v_tx_log_cold_decoded",
        )

        // 검증 쉘 스크립트 LF 개행 확인
        assertTrue(Files.exists(verifyScriptPath), "Missing $verifyScriptPath")
        val scriptBytes = Files.readAllBytes(verifyScriptPath)
        assertTrue(scriptBytes.none { it == '\r'.code.toByte() }, "$verifyScriptPath must use LF line endings")
    }
}
