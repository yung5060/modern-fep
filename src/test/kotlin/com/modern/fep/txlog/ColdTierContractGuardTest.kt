package com.modern.fep.txlog

import com.modern.fep.tcp.protocol.FixedLengthTelegramLayout
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path

/**
 * Step 5 — Cold 영역 (SeaweedFS + PyIceberg ZSTD Parquet + DuckDB) 아키텍처·오프셋 계약 가드 테스트.
 */
class ColdTierContractGuardTest {

    private val schemaPy: Path = Path.of("cold-loader", "schema.py")
    private val loaderPy: Path = Path.of("cold-loader", "loader.py")
    private val queryPy: Path = Path.of("cold-loader", "query_cold.py")
    private val webUiPy: Path = Path.of("cold-loader", "web_ui.py")
    private val dockerfile: Path = Path.of("cold-loader", "Dockerfile")
    private val readme: Path = Path.of("infra", "cold", "README.md")
    private val verifyScript: Path = Path.of("scripts", "verify-cold-iceberg.sh")

    @Test
    fun `Cold 적재기 스키마가 ZSTD Parquet, BinaryType 원문 보존, EUC-KR 오프셋을 정확히 준수한다`() {
        assertTrue(Files.exists(schemaPy), "Missing $schemaPy")
        assertTrue(Files.exists(loaderPy), "Missing $loaderPy")
        assertTrue(Files.exists(queryPy), "Missing $queryPy")
        assertTrue(Files.exists(webUiPy), "Missing $webUiPy")
        assertTrue(Files.exists(dockerfile), "Missing $dockerfile")

        val webUiSrc = Files.readString(webUiPy, StandardCharsets.UTF_8)
        assertTrue(webUiSrc.contains("DUCKDB_MEMORY_LIMIT"), "Cold Web UI must enforce DuckDB memory_limit to prevent OOM")
        assertTrue(webUiSrc.contains("to_arrow_batch_reader()"), "Cold Web UI must stream Arrow batches instead of loading all 3.5MB rows")
        assertTrue(webUiSrc.contains("/api/cold/download"), "Cold Web UI must expose streaming raw download endpoint")

        val schemaSrc = Files.readString(schemaPy, StandardCharsets.UTF_8)
        assertTrue(schemaSrc.contains("\"write.parquet.compression-codec\": \"zstd\""), "Iceberg must use ZSTD Parquet")
        assertTrue(schemaSrc.contains("BinaryType()"), "Iceberg raw_payload must be BinaryType")
        assertTrue(schemaSrc.contains("pa.binary()"), "Arrow raw_payload must be pa.binary()")
        assertTrue(schemaSrc.contains("base64.b64decode"), "raw_payload_b64 must be decoded to raw bytes")

        // Kotlin FixedLengthTelegramLayout 오프셋과 100% 일치 검증
        assertTrue(schemaSrc.contains("CUSTOMER_NAME_OFFSET = ${FixedLengthTelegramLayout.CUSTOMER_NAME_OFFSET}"))
        assertTrue(schemaSrc.contains("CUSTOMER_NAME_LENGTH = ${FixedLengthTelegramLayout.CUSTOMER_NAME_LENGTH}"))
        assertTrue(schemaSrc.contains("AMOUNT_OFFSET = ${FixedLengthTelegramLayout.AMOUNT_OFFSET}"))
        assertTrue(schemaSrc.contains("AMOUNT_LENGTH = ${FixedLengthTelegramLayout.AMOUNT_LENGTH}"))
        assertTrue(schemaSrc.contains("MEMO_OFFSET = ${FixedLengthTelegramLayout.MEMO_OFFSET}"))

        val loaderSrc = Files.readString(loaderPy, StandardCharsets.UTF_8)
        assertTrue(loaderSrc.contains("\"enable.auto.commit\": False"), "Must disable auto commit until Iceberg append succeeds")
        assertTrue(loaderSrc.contains("consumer.commit(asynchronous=False)"), "Must commit Kafka offsets after Iceberg append")
        assertTrue(loaderSrc.contains("BATCH_MAX_BYTES"), "Cold loader must support byte-based early flush (BATCH_MAX_BYTES)")
        assertTrue(
            loaderSrc.contains("\"max.partition.fetch.bytes\": 10 * 1024 * 1024"),
            "Cold loader must allow 10MB partition fetch for large telegrams",
        )
        assertTrue(
            loaderSrc.contains("\"fetch.max.bytes\": 16 * 1024 * 1024"),
            "Cold loader must allow >= 16MB total fetch for large telegrams",
        )
    }

    @Test
    fun `Cold 인프라 구성 가이드가 리소스 상한을 명시하고 검증 쉘이 순수 LF 개행을 유지한다`() {
        assertTrue(Files.exists(readme), "Missing $readme")
        val readmeText = Files.readString(readme, StandardCharsets.UTF_8)
        assertTrue(readmeText.contains("cpus: \"0.5\""), "Cold services must declare explicit CPU limits")
        assertTrue(readmeText.contains("memory: 512m"), "SeaweedFS must declare explicit memory limit")
        assertTrue(readmeText.contains("memory: 384m"), "cold-loader must declare explicit memory limit")

        assertTrue(Files.exists(verifyScript), "Missing $verifyScript")
        val bytes = Files.readAllBytes(verifyScript)
        assertTrue(bytes.none { it == '\r'.code.toByte() }, "$verifyScript must use LF line endings")
    }
}
