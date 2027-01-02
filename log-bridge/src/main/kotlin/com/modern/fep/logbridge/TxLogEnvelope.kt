package com.modern.fep.logbridge

import com.fasterxml.jackson.annotation.JsonProperty
import jakarta.jms.BytesMessage
import jakarta.jms.Message
import jakarta.jms.TextMessage
import java.nio.charset.StandardCharsets
import java.util.Base64

/**
 * Kafka 토픽(`fep-tx-raw`)에 `JSONEachRow` 단일 라인 포맷으로 발행되는 거래 로그 Envelope.
 *
 * 설계 원칙:
 * - 실무 금융 표준전문 공통부 52B(`[0..8) TOTAL_LENGTH`, `[8..40) GUID 32B`, `[40..48) INTERFACE_ID`, `[48..52) RESPONSE_CODE`)와
 *   JMS 실행 메타데이터만 구조화한다.
 * - EUC-KR 개별부 본문은 일절 문자열 변환·파싱하지 않고 원문 바이트 그대로 `raw_payload_b64`에 담아
 *   Hot(ClickHouse `base64Decode`) 및 Cold(PyIceberg `base64.b64decode`)에서 바이트 오프셋을 100% 보존한다.
 */
data class TxLogEnvelope(
    @get:JsonProperty("event_time_ms")
    val eventTimeMs: Long,
    @get:JsonProperty("ingested_time_ms")
    val ingestedTimeMs: Long,
    @get:JsonProperty("guid")
    val guid: String,
    @get:JsonProperty("interface_id")
    val interfaceId: String,
    @get:JsonProperty("response_code")
    val responseCode: String,
    @get:JsonProperty("direction")
    val direction: String,
    @get:JsonProperty("channel_id")
    val channelId: String,
    @get:JsonProperty("elapsed_ms")
    val elapsedMs: Long,
    @get:JsonProperty("payload_size")
    val payloadSize: Int,
    @get:JsonProperty("raw_payload_b64")
    val rawPayloadB64: String,
)

/**
 * ActiveMQ Artemis `BytesMessage`를 파싱 없이 얇게 [TxLogEnvelope]로 변환하는 매퍼.
 */
object TxLogEnvelopeMapper {

    const val HEADER_DIRECTION = "FEP_LOG_DIRECTION"
    const val HEADER_GUID = "FEP_LOG_GUID"
    const val HEADER_CHANNEL_ID = "FEP_LOG_CHANNEL_ID"
    const val HEADER_EVENT_TIME_MS = "FEP_LOG_EVENT_TIME_MS"
    const val HEADER_ELAPSED_MS = "FEP_LOG_ELAPSED_MS"

    private const val TOTAL_LENGTH_OFFSET = 0
    private const val TOTAL_LENGTH_FIELD_LENGTH = 8
    private const val GUID_OFFSET = 8
    private const val GUID_LENGTH = 32
    private const val INTERFACE_ID_OFFSET = 40
    private const val INTERFACE_ID_LENGTH = 8
    private const val RESPONSE_CODE_OFFSET = 48
    private const val RESPONSE_CODE_LENGTH = 4
    private const val COMMON_HEADER_LENGTH = 52
    private const val LEGACY_SHORT_GUID_LENGTH = 12

    private val base64Encoder = Base64.getEncoder()

    fun fromJmsMessage(
        message: Message,
        ingestedTimeMs: Long = System.currentTimeMillis(),
    ): TxLogEnvelope {
        val rawPayload = extractRawBytes(message)
        val headerGuid = readStringPropertyOrNull(message, HEADER_GUID)
            ?: runCatching { message.jmsCorrelationID?.trim()?.takeIf { it.isNotEmpty() } }.getOrNull()
        val direction = readStringPropertyOrNull(message, HEADER_DIRECTION) ?: "UNKNOWN"
        val channelId = readStringPropertyOrNull(message, HEADER_CHANNEL_ID) ?: ""
        val eventTimeMs = readLongPropertyOrNull(message, HEADER_EVENT_TIME_MS)
            ?: runCatching { message.jmsTimestamp.takeIf { it > 0L } }.getOrNull()
            ?: ingestedTimeMs
        val elapsedMs = readLongPropertyOrNull(message, HEADER_ELAPSED_MS) ?: -1L

        return fromRawBytes(
            rawPayload = rawPayload,
            direction = direction,
            headerGuid = headerGuid,
            channelId = channelId,
            eventTimeMs = eventTimeMs,
            ingestedTimeMs = ingestedTimeMs,
            elapsedMs = elapsedMs,
        )
    }

    fun fromRawBytes(
        rawPayload: ByteArray,
        direction: String,
        headerGuid: String? = null,
        channelId: String = "",
        eventTimeMs: Long = System.currentTimeMillis(),
        ingestedTimeMs: Long = System.currentTimeMillis(),
        elapsedMs: Long = -1L,
    ): TxLogEnvelope {
        val guid = headerGuid?.trim()?.takeIf { it.isNotEmpty() }
            ?: when {
                rawPayload.size >= GUID_OFFSET + GUID_LENGTH &&
                    isAsciiPrintable(rawPayload, GUID_OFFSET, GUID_LENGTH) ->
                    String(rawPayload, GUID_OFFSET, GUID_LENGTH, StandardCharsets.US_ASCII).trim()

                rawPayload.size >= LEGACY_SHORT_GUID_LENGTH &&
                    isAsciiPrintable(rawPayload, 0, LEGACY_SHORT_GUID_LENGTH) ->
                    String(rawPayload, 0, LEGACY_SHORT_GUID_LENGTH, StandardCharsets.US_ASCII).trim()

                else -> ""
            }

        val hasFixedCommonHeader = rawPayload.size >= COMMON_HEADER_LENGTH &&
            isAsciiPrintable(rawPayload, TOTAL_LENGTH_OFFSET, TOTAL_LENGTH_FIELD_LENGTH) &&
            isAsciiPrintable(rawPayload, INTERFACE_ID_OFFSET, INTERFACE_ID_LENGTH + RESPONSE_CODE_LENGTH)

        val interfaceId = if (hasFixedCommonHeader) {
            String(rawPayload, INTERFACE_ID_OFFSET, INTERFACE_ID_LENGTH, StandardCharsets.US_ASCII).trim()
        } else {
            ""
        }

        val responseCode = if (hasFixedCommonHeader) {
            String(rawPayload, RESPONSE_CODE_OFFSET, RESPONSE_CODE_LENGTH, StandardCharsets.US_ASCII).trim()
        } else {
            ""
        }

        return TxLogEnvelope(
            eventTimeMs = eventTimeMs,
            ingestedTimeMs = ingestedTimeMs,
            guid = guid,
            interfaceId = interfaceId,
            responseCode = responseCode,
            direction = direction,
            channelId = channelId,
            elapsedMs = elapsedMs,
            payloadSize = rawPayload.size,
            rawPayloadB64 = base64Encoder.encodeToString(rawPayload),
        )
    }

    private fun extractRawBytes(message: Message): ByteArray = when (message) {
        is BytesMessage -> {
            val len = message.bodyLength.toInt()
            if (len <= 0) ByteArray(0) else ByteArray(len).also { message.readBytes(it) }
        }

        is TextMessage -> (message.text ?: "").toByteArray(StandardCharsets.UTF_8)
        else -> ByteArray(0)
    }

    private fun readStringPropertyOrNull(message: Message, name: String): String? =
        runCatching {
            if (message.propertyExists(name)) {
                message.getStringProperty(name)?.trim()?.takeIf { it.isNotEmpty() }
            } else {
                null
            }
        }.getOrNull()

    private fun readLongPropertyOrNull(message: Message, name: String): Long? =
        runCatching {
            if (message.propertyExists(name)) message.getLongProperty(name) else null
        }.getOrNull()

    private fun isAsciiPrintable(bytes: ByteArray, offset: Int, length: Int): Boolean {
        for (i in offset until (offset + length)) {
            val v = bytes[i].toInt() and 0xFF
            if (v < 0x20 || v > 0x7E) return false
        }
        return true
    }
}
