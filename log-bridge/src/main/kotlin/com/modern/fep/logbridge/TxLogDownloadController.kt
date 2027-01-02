package com.modern.fep.logbridge

import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.core.io.buffer.DataBuffer
import org.springframework.http.ContentDisposition
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.http.server.reactive.ServerHttpResponse
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.reactive.function.client.WebClient
import org.springframework.web.util.UriComponentsBuilder
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import java.nio.charset.StandardCharsets
import java.util.Base64

/**
 * Grafana Detail 패널에서 대용량(3~4MB+) 거래 전문 원문을 브라우저 프리징 없이
 * 파일로 즉시 스트리밍 다운로드할 수 있게 해주는 읽기 전용 엔드포인트.
 *
 * - `encoding=utf8`  : ClickHouse `v_tx_log_decoded.raw_payload_text` (`.txt`, UTF-8 평문)
 * - `encoding=euckr` : ClickHouse `tx_log_hot.raw_payload` (`.euckr.bin`, EUC-KR 원본 바이트)
 * - ClickHouse HTTP 파라미터 바인딩 + 엄격한 정규식 검증으로 SQL Injection 및 경로 조작을 원천 차단한다.
 * - `Flux<DataBuffer>` 스트리밍으로 3~4MB 원문을 JVM 힙에 통째로 적재하지 않고 그대로 전달한다.
 */
@RestController
@RequestMapping("/api/logs")
@ConditionalOnProperty(
    prefix = "fep.logbridge.clickhouse",
    name = ["enabled"],
    havingValue = "true",
    matchIfMissing = true,
)
class TxLogDownloadController(
    private val properties: LogBridgeProperties,
) {
    private val logger = LoggerFactory.getLogger(TxLogDownloadController::class.java)
    private val webClient: WebClient = WebClient.builder().build()

    @GetMapping("/download")
    fun downloadRawPayload(
        @RequestParam guid: String,
        @RequestParam(required = false, defaultValue = "") direction: String,
        @RequestParam(required = false, defaultValue = "utf8") encoding: String,
        @RequestParam(required = false, defaultValue = "hot") tier: String,
        response: ServerHttpResponse,
    ): Mono<Void> {
        val cleanGuid = guid.trim()
        val cleanDirection = direction.trim().uppercase()
        val cleanEncoding = encoding.trim().lowercase()
        val cleanTier = tier.trim().lowercase()

        if (!GUID_PATTERN.matches(cleanGuid)) {
            return writeError(response, HttpStatus.BAD_REQUEST, "Invalid guid parameter.")
        }
        if (cleanDirection.isNotEmpty() && !DIRECTION_PATTERN.matches(cleanDirection)) {
            return writeError(response, HttpStatus.BAD_REQUEST, "Invalid direction parameter.")
        }
        if (cleanEncoding != ENCODING_UTF8 && cleanEncoding != ENCODING_EUCKR) {
            return writeError(response, HttpStatus.BAD_REQUEST, "encoding must be 'utf8' or 'euckr'.")
        }
        if (cleanTier != TIER_HOT && cleanTier != TIER_COLD) {
            return writeError(response, HttpStatus.BAD_REQUEST, "tier must be 'hot' or 'cold'.")
        }

        val ch = properties.clickhouse
        if (!DATABASE_PATTERN.matches(ch.database)) {
            return writeError(response, HttpStatus.INTERNAL_SERVER_ERROR, "Invalid ClickHouse database configuration.")
        }

        val sql = when {
            cleanTier == TIER_COLD && cleanEncoding == ENCODING_EUCKR -> """
                SELECT raw_payload
                FROM ${ch.database}.v_tx_log_cold_decoded
                WHERE guid = {guid:String}
                  AND ({direction:String} = '' OR direction = {direction:String})
                ORDER BY event_time DESC
                LIMIT 1
                FORMAT RawBLOB
            """.trimIndent()

            cleanTier == TIER_COLD -> """
                SELECT raw_payload_text
                FROM ${ch.database}.v_tx_log_cold_decoded
                WHERE guid = {guid:String}
                  AND ({direction:String} = '' OR direction = {direction:String})
                ORDER BY event_time DESC
                LIMIT 1
                FORMAT RawBLOB
            """.trimIndent()

            cleanEncoding == ENCODING_EUCKR -> """
                SELECT raw_payload
                FROM ${ch.database}.tx_log_hot
                WHERE guid = {guid:String}
                  AND ({direction:String} = '' OR direction = {direction:String})
                ORDER BY event_time DESC
                LIMIT 1
                FORMAT RawBLOB
            """.trimIndent()

            else -> """
                SELECT raw_payload_text
                FROM ${ch.database}.v_tx_log_decoded
                WHERE guid = {guid:String}
                  AND ({direction:String} = '' OR direction = {direction:String})
                ORDER BY event_time DESC
                LIMIT 1
                FORMAT RawBLOB
            """.trimIndent()
        }

        val uri = UriComponentsBuilder.fromUriString(ch.url.trimEnd('/'))
            .path("/")
            .queryParam("database", ch.database)
            .queryParam("param_guid", cleanGuid)
            .queryParam("param_direction", cleanDirection)
            .build()
            .encode()
            .toUri()

        val basicToken = Base64.getEncoder()
            .encodeToString("${ch.username}:${ch.password}".toByteArray(StandardCharsets.UTF_8))

        val suffix = if (cleanDirection.isNotEmpty()) "_$cleanDirection" else ""
        val ext = if (cleanEncoding == ENCODING_EUCKR) ".euckr.bin" else ".txt"
        val filename = "$cleanGuid$suffix$ext"
        val contentType = if (cleanEncoding == ENCODING_EUCKR) {
            MediaType.APPLICATION_OCTET_STREAM
        } else {
            MediaType("text", "plain", StandardCharsets.UTF_8)
        }

        return webClient.post()
            .uri(uri)
            .header(HttpHeaders.AUTHORIZATION, "Basic $basicToken")
            .contentType(MediaType.TEXT_PLAIN)
            .bodyValue(sql)
            .exchangeToMono { chRes ->
                if (!chRes.statusCode().is2xxSuccessful) {
                    chRes.bodyToMono(String::class.java)
                        .defaultIfEmpty("")
                        .flatMap { errBody ->
                            logger.warn(
                                "ClickHouse download query failed (status={}, guid={}): {}",
                                chRes.statusCode(),
                                cleanGuid,
                                errBody.take(300),
                            )
                            writeError(response, HttpStatus.BAD_GATEWAY, "ClickHouse query failed: ${chRes.statusCode()}")
                        }
                } else {
                    chRes.bodyToFlux(DataBuffer::class.java)
                        .switchOnFirst(
                            { signal, flux ->
                                when {
                                    signal.hasValue() -> {
                                        response.statusCode = HttpStatus.OK
                                        response.headers.contentType = contentType
                                        response.headers.contentDisposition = ContentDisposition.attachment()
                                            .filename(filename, StandardCharsets.UTF_8)
                                            .build()
                                        response.writeWith(flux)
                                    }

                                    signal.isOnError -> Flux.error(signal.throwable ?: IllegalStateException("Stream error"))
                                    else -> writeError(
                                        response,
                                        HttpStatus.NOT_FOUND,
                                        "Transaction log not found for guid=$cleanGuid",
                                    )
                                }
                            },
                            false,
                        )
                        .then()
                }
            }
            .onErrorResume { ex ->
                logger.error("Failed to stream raw payload from ClickHouse (guid={})", cleanGuid, ex)
                if (response.isCommitted) {
                    Mono.error(ex)
                } else {
                    writeError(response, HttpStatus.BAD_GATEWAY, "Failed to fetch raw payload from ClickHouse.")
                }
            }
    }

    private fun writeError(response: ServerHttpResponse, status: HttpStatus, message: String): Mono<Void> {
        response.statusCode = status
        response.headers.contentType = MediaType("text", "plain", StandardCharsets.UTF_8)
        val buffer = response.bufferFactory().wrap(message.toByteArray(StandardCharsets.UTF_8))
        return response.writeWith(Mono.just(buffer))
    }

    companion object {
        const val ENCODING_UTF8 = "utf8"
        const val ENCODING_EUCKR = "euckr"
        const val TIER_HOT = "hot"
        const val TIER_COLD = "cold"

        private val GUID_PATTERN = Regex("^[A-Za-z0-9._-]{1,64}$")
        private val DIRECTION_PATTERN = Regex("^[A-Z0-9_]{1,32}$")
        private val DATABASE_PATTERN = Regex("^[A-Za-z0-9_]{1,64}$")
    }
}
