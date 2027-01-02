package com.modern.fep.logbridge

import com.sun.net.httpserver.HttpServer
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.http.HttpHeaders
import org.springframework.test.web.reactive.server.WebTestClient
import java.net.InetSocketAddress
import java.nio.charset.Charset
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicReference

class TxLogDownloadControllerTest {

    private lateinit var mockClickHouse: HttpServer
    private lateinit var webTestClient: WebTestClient

    private val lastQueryPath = AtomicReference<String>("")
    private val lastSqlBody = AtomicReference<String>("")
    private val lastAuthHeader = AtomicReference<String>("")
    private val nextResponseBytes = AtomicReference<ByteArray>(ByteArray(0))

    @BeforeEach
    fun setUp() {
        mockClickHouse = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        mockClickHouse.createContext("/") { exchange ->
            lastQueryPath.set(exchange.requestURI.rawQuery ?: "")
            lastAuthHeader.set(exchange.requestHeaders.getFirst("Authorization") ?: "")
            lastSqlBody.set(String(exchange.requestBody.readAllBytes(), StandardCharsets.UTF_8))

            val payload = nextResponseBytes.get()
            exchange.sendResponseHeaders(200, payload.size.toLong())
            exchange.responseBody.use { os ->
                if (payload.isNotEmpty()) {
                    os.write(payload)
                }
            }
        }
        mockClickHouse.start()

        val props = LogBridgeProperties(
            clickhouse = LogBridgeProperties.ClickHouseDownloadProperties(
                enabled = true,
                url = "http://127.0.0.1:${mockClickHouse.address.port}",
                database = "fep_logs",
                username = "fep_admin",
                password = "secret",
            ),
        )
        webTestClient = WebTestClient.bindToController(TxLogDownloadController(props))
            .configureClient()
            .codecs { it.defaultCodecs().maxInMemorySize(10 * 1024 * 1024) }
            .build()
    }

    @AfterEach
    fun tearDown() {
        mockClickHouse.stop(0)
    }

    @Test
    fun `3_5MB 대용량 UTF-8 원문을 ClickHouse에서 스트리밍으로 파일 다운로드한다`() {
        val guid = "20270102172300001OBBIG0000000001"
        val largeUtf8 = ("03672084${guid}BATCH_TX0000홍길동" + "대용량정산행_0123456789|".repeat(90_000))
            .toByteArray(StandardCharsets.UTF_8)
        nextResponseBytes.set(largeUtf8)

        val result = webTestClient.get()
            .uri("/api/logs/download?guid=$guid&direction=OUTBOUND_RES&encoding=utf8")
            .exchange()
            .expectStatus().isOk
            .expectHeader().value(HttpHeaders.CONTENT_DISPOSITION) { cd ->
                assertTrue(cd.contains("attachment"), "Expected attachment header: $cd")
                assertTrue(cd.contains("${guid}_OUTBOUND_RES.txt"), "Unexpected filename: $cd")
            }
            .expectBody(ByteArray::class.java)
            .returnResult()

        assertArrayEquals(largeUtf8, result.responseBody)
        assertTrue(lastQueryPath.get().contains("param_guid=$guid"))
        assertTrue(lastQueryPath.get().contains("param_direction=OUTBOUND_RES"))
        assertTrue(lastSqlBody.get().contains("fep_logs.v_tx_log_decoded"))
        assertTrue(lastSqlBody.get().contains("FORMAT RawBLOB"))
        assertTrue(lastAuthHeader.get().startsWith("Basic "))
    }

    @Test
    fun `encoding=euckr 지정 시 순수 EUC-KR 원본 바이트를 bin 파일로 다운로드한다`() {
        val guid = "20270102172300002VNBIG0000000002"
        val eucKrBytes = "홍길동원본바이트".toByteArray(Charset.forName("EUC-KR"))
        nextResponseBytes.set(eucKrBytes)

        val result = webTestClient.get()
            .uri("/api/logs/download?guid=$guid&direction=INBOUND_RES&encoding=euckr")
            .exchange()
            .expectStatus().isOk
            .expectHeader().value(HttpHeaders.CONTENT_DISPOSITION) { cd ->
                assertTrue(cd.contains("${guid}_INBOUND_RES.euckr.bin"), "Unexpected filename: $cd")
            }
            .expectBody(ByteArray::class.java)
            .returnResult()

        assertArrayEquals(eucKrBytes, result.responseBody)
        assertTrue(lastSqlBody.get().contains("fep_logs.tx_log_hot"))
    }

    @Test
    fun `tier=cold 지정 시 ClickHouse S3 Cold 뷰에서 UTF-8 및 EUC-KR 원문을 다운로드한다`() {
        val guid = "20270102181400001OBCLD0000000001"
        val coldText = "00000094${guid}BANK_TRF0000홍길동".toByteArray(StandardCharsets.UTF_8)
        nextResponseBytes.set(coldText)

        val utf8Result = webTestClient.get()
            .uri("/api/logs/download?guid=$guid&direction=OUTBOUND_RES&encoding=utf8&tier=cold")
            .exchange()
            .expectStatus().isOk
            .expectBody(ByteArray::class.java)
            .returnResult()

        assertArrayEquals(coldText, utf8Result.responseBody)
        assertTrue(lastSqlBody.get().contains("fep_logs.v_tx_log_cold_decoded"))
        assertTrue(lastSqlBody.get().contains("SELECT raw_payload_text"))

        val eucKrBytes = "콜드원문바이트".toByteArray(Charset.forName("EUC-KR"))
        nextResponseBytes.set(eucKrBytes)
        val euckrResult = webTestClient.get()
            .uri("/api/logs/download?guid=$guid&direction=OUTBOUND_RES&encoding=euckr&tier=cold")
            .exchange()
            .expectStatus().isOk
            .expectBody(ByteArray::class.java)
            .returnResult()

        assertArrayEquals(eucKrBytes, euckrResult.responseBody)
        assertTrue(lastSqlBody.get().contains("fep_logs.v_tx_log_cold_decoded"))
        assertTrue(lastSqlBody.get().contains("SELECT raw_payload\n"))

        webTestClient.get()
            .uri("/api/logs/download?guid=$guid&tier=invalid")
            .exchange()
            .expectStatus().isBadRequest
    }

    @Test
    fun `SQL 인젝션 시도 등 비정상 파라미터는 ClickHouse 호출 없이 400으로 즉시 차단하고 미존재 GUID는 404를 반환한다`() {
        webTestClient.get()
            .uri("/api/logs/download?guid=bad%27%3BDROP+TABLE")
            .exchange()
            .expectStatus().isBadRequest
        assertEquals("", lastSqlBody.get(), "Invalid guid must never reach ClickHouse")

        nextResponseBytes.set(ByteArray(0))
        webTestClient.get()
            .uri("/api/logs/download?guid=20270102172300999NONE00000000099")
            .exchange()
            .expectStatus().isNotFound
    }
}
