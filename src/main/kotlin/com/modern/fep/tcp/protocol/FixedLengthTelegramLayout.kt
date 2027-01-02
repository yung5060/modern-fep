package com.modern.fep.tcp.protocol

import java.nio.charset.Charset
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.time.ZoneId
import java.time.format.DateTimeFormatter

/**
 * 실무 금융권 표준전문 규격을 반영한 EUC-KR 고정길이 전문 레이아웃 및 바이트 단위 인코딩/슬라이싱 유틸리티.
 *
 * 전체 전문 `ByteArray` 기준 (공통부 52B + 고정 개별부 32B + 가변 메모):
 * - `[0..8)`   (8B) : `TOTAL_LENGTH`  — ASCII 숫자, 좌측 `'0'` 패딩 (자신 8B를 포함한 전체 전문 바이트 길이)
 * - `[8..40)`  (32B): `GUID` (GID)    — ASCII 32자리 날짜(시분초ms) 기반 거래고유번호
 *                                       (예: `yyyyMMddHHmmssSSS`(17B) + 채널(2B) + 인스턴스태그(4B) + 순번(9B))
 * - `[40..48)` (8B) : `INTERFACE_ID`  — ASCII, 우측 공백(`0x20`) 패딩 (예: `CARD_AUT`, `BANK_TRF`)
 * - `[48..52)` (4B) : `RESPONSE_CODE` — ASCII, 우측 공백 패딩 (`REQ `, `0000`, `9001`, `9999`)
 * - `[52..72)` (20B): `CUSTOMER_NAME` — **EUC-KR** (한글 2B/자), 우측 공백(`0x20`) 패딩
 * - `[72..84)` (12B): `AMOUNT`        — ASCII 숫자, 좌측 `'0'` 패딩 (예: `000000050000`)
 * - `[84..)`   (가변): `MEMO`          — **EUC-KR** 가변 개별부 원문
 */
object FixedLengthTelegramLayout {

    val EUC_KR: Charset = Charset.forName("EUC-KR")
    private val KST_ZONE: ZoneId = ZoneId.of("Asia/Seoul")
    private val GUID_TIMESTAMP_FORMATTER: DateTimeFormatter =
        DateTimeFormatter.ofPattern("yyyyMMddHHmmssSSS").withZone(KST_ZONE)

    const val TOTAL_LENGTH_OFFSET = 0
    const val TOTAL_LENGTH_FIELD_LENGTH = 8

    const val GUID_OFFSET = 8
    const val GUID_LENGTH = 32

    const val INTERFACE_ID_OFFSET = 40
    const val INTERFACE_ID_LENGTH = 8

    const val RESPONSE_CODE_OFFSET = 48
    const val RESPONSE_CODE_LENGTH = 4

    const val COMMON_HEADER_LENGTH = 52

    const val CUSTOMER_NAME_OFFSET = 52
    const val CUSTOMER_NAME_LENGTH = 20

    const val AMOUNT_OFFSET = 72
    const val AMOUNT_LENGTH = 12

    const val MEMO_OFFSET = 84
    const val MIN_FIXED_BODY_LENGTH = 84

    const val CODE_REQUEST = "REQ "
    const val CODE_SUCCESS = "0000"
    const val CODE_DECLINED = "9001"
    const val CODE_TIMEOUT = "9999"

    private const val ASCII_SPACE: Byte = 0x20
    private const val ASCII_ZERO: Byte = '0'.code.toByte()

    data class CommonHeader(
        val telegramLength: Int,
        val guid: String,
        val interfaceId: String,
        val responseCode: String,
    )

    data class FixedTelegramView(
        val telegramLength: String,
        val guid: String,
        val interfaceId: String,
        val responseCode: String,
        val customerName: String,
        val amount: Long,
        val amountRaw: String,
        val memo: String,
        val totalBytes: Int,
    )

    /**
     * 실무 금융권 날짜·시분초(ms) 기반 32자리 표준 GUID를 생성한다.
     * 포맷: `yyyyMMddHHmmssSSS`(17B) + `channelPrefix`(2B) + `nodeTag`(4B) + `sequence`(9B) = 32B
     */
    fun generateGuid(
        channelPrefix: String,
        nodeTag: String,
        sequence: Long,
        instant: Instant = Instant.now(),
    ): String {
        val ts = GUID_TIMESTAMP_FORMATTER.format(instant)
        val ch = channelPrefix.trim().uppercase().padEnd(2, 'X').substring(0, 2)
        val tag = nodeTag.trim().uppercase().padEnd(4, '0').substring(0, 4)
        val seq = (Math.floorMod(sequence, 1_000_000_000L)).toString().padStart(9, '0')
        return "$ts$ch$tag$seq"
    }

    /**
     * EUC-KR 바이트 오프셋 규격에 맞춰 8바이트 전체 전문 길이가 첫 필드에 포함된
     * 표준 고정길이 전문 `ByteArray`를 생성한다.
     * 한글 멀티바이트 문자가 고정 길이 경계에서 반쪽 깨지지 않도록 안전하게 절단한다.
     */
    fun encode(
        guid: String,
        interfaceId: String,
        responseCode: String = CODE_REQUEST,
        customerName: String,
        amount: Long,
        memo: String = "",
    ): ByteArray {
        require(amount >= 0L) { "amount must be >= 0, but was $amount" }

        val guidBytes = encodeFixedBytes(guid, GUID_LENGTH, StandardCharsets.US_ASCII, padLeft = false, padByte = ASCII_SPACE)
        val interfaceBytes = encodeFixedBytes(interfaceId, INTERFACE_ID_LENGTH, StandardCharsets.US_ASCII, padLeft = false, padByte = ASCII_SPACE)
        val responseCodeBytes = encodeFixedBytes(responseCode, RESPONSE_CODE_LENGTH, StandardCharsets.US_ASCII, padLeft = false, padByte = ASCII_SPACE)
        val customerNameBytes = encodeFixedBytes(customerName, CUSTOMER_NAME_LENGTH, EUC_KR, padLeft = false, padByte = ASCII_SPACE)
        val amountBytes = encodeFixedBytes(amount.toString(), AMOUNT_LENGTH, StandardCharsets.US_ASCII, padLeft = true, padByte = ASCII_ZERO)
        val memoBytes = if (memo.isEmpty()) ByteArray(0) else memo.toByteArray(EUC_KR)

        val totalSize = MIN_FIXED_BODY_LENGTH + memoBytes.size
        val lengthBytes = encodeFixedBytes(
            totalSize.toString(),
            TOTAL_LENGTH_FIELD_LENGTH,
            StandardCharsets.US_ASCII,
            padLeft = true,
            padByte = ASCII_ZERO,
        )

        val result = ByteArray(totalSize)
        lengthBytes.copyInto(result, TOTAL_LENGTH_OFFSET)
        guidBytes.copyInto(result, GUID_OFFSET)
        interfaceBytes.copyInto(result, INTERFACE_ID_OFFSET)
        responseCodeBytes.copyInto(result, RESPONSE_CODE_OFFSET)
        customerNameBytes.copyInto(result, CUSTOMER_NAME_OFFSET)
        amountBytes.copyInto(result, AMOUNT_OFFSET)
        if (memoBytes.isNotEmpty()) {
            memoBytes.copyInto(result, MEMO_OFFSET)
        }
        return result
    }

    /**
     * 요청 원문 바이트의 `[52..)` EUC-KR 개별부를 단 1바이트도 건드리지 않고
     * 공통부 응답코드(`[48..52)`)와 `[0..8)` 전체 전문 길이만 갱신한 응답 전문 `ByteArray`를 생성한다.
     */
    fun buildResponse(requestPayload: ByteArray, responseCode: String): ByteArray {
        require(requestPayload.size >= COMMON_HEADER_LENGTH) {
            "Payload length ${requestPayload.size} is shorter than common header length $COMMON_HEADER_LENGTH"
        }
        val response = requestPayload.copyOf()
        val lengthBytes = encodeFixedBytes(
            value = response.size.toString(),
            fixedLength = TOTAL_LENGTH_FIELD_LENGTH,
            charset = StandardCharsets.US_ASCII,
            padLeft = true,
            padByte = ASCII_ZERO,
        )
        val codeBytes = encodeFixedBytes(
            value = responseCode,
            fixedLength = RESPONSE_CODE_LENGTH,
            charset = StandardCharsets.US_ASCII,
            padLeft = false,
            padByte = ASCII_SPACE,
        )
        lengthBytes.copyInto(response, TOTAL_LENGTH_OFFSET)
        codeBytes.copyInto(response, RESPONSE_CODE_OFFSET)
        return response
    }

    /**
     * 원문 `ByteArray`를 String 변환 없이 앞 52바이트 공통부만 안전하게 슬라이싱한다.
     * 52바이트 미만 짧은 전문이면 `null`을 반환한다.
     */
    fun extractCommonHeaderOrNull(payload: ByteArray): CommonHeader? {
        if (payload.size < COMMON_HEADER_LENGTH) return null
        val lenStr = String(payload, TOTAL_LENGTH_OFFSET, TOTAL_LENGTH_FIELD_LENGTH, StandardCharsets.US_ASCII).trim()
        val parsedLen = lenStr.toIntOrNull() ?: payload.size
        return CommonHeader(
            telegramLength = parsedLen,
            guid = String(payload, GUID_OFFSET, GUID_LENGTH, StandardCharsets.US_ASCII).trim(),
            interfaceId = String(payload, INTERFACE_ID_OFFSET, INTERFACE_ID_LENGTH, StandardCharsets.US_ASCII).trim(),
            responseCode = String(payload, RESPONSE_CODE_OFFSET, RESPONSE_CODE_LENGTH, StandardCharsets.US_ASCII).trim(),
        )
    }

    /**
     * 원문 `ByteArray`에서 EUC-KR 바이트 오프셋 슬라이싱으로 전체 필드를 판독한다 (Schema-on-Read 검증용).
     */
    fun decode(payload: ByteArray): FixedTelegramView {
        require(payload.size >= MIN_FIXED_BODY_LENGTH) {
            "Payload length ${payload.size} is shorter than minimum fixed telegram length $MIN_FIXED_BODY_LENGTH"
        }
        val telegramLength = String(payload, TOTAL_LENGTH_OFFSET, TOTAL_LENGTH_FIELD_LENGTH, StandardCharsets.US_ASCII)
        val guid = String(payload, GUID_OFFSET, GUID_LENGTH, StandardCharsets.US_ASCII).trim()
        val interfaceId = String(payload, INTERFACE_ID_OFFSET, INTERFACE_ID_LENGTH, StandardCharsets.US_ASCII).trim()
        val responseCode = String(payload, RESPONSE_CODE_OFFSET, RESPONSE_CODE_LENGTH, StandardCharsets.US_ASCII).trim()
        val customerName = String(payload, CUSTOMER_NAME_OFFSET, CUSTOMER_NAME_LENGTH, EUC_KR).trimEnd()
        val amountRaw = String(payload, AMOUNT_OFFSET, AMOUNT_LENGTH, StandardCharsets.US_ASCII)
        val amount = amountRaw.trim().toLongOrNull()
            ?: throw IllegalArgumentException("Invalid numeric amount field at [$AMOUNT_OFFSET..<$MEMO_OFFSET): '$amountRaw'")
        val memo = if (payload.size > MEMO_OFFSET) {
            String(payload, MEMO_OFFSET, payload.size - MEMO_OFFSET, EUC_KR)
        } else {
            ""
        }

        return FixedTelegramView(
            telegramLength = telegramLength,
            guid = guid,
            interfaceId = interfaceId,
            responseCode = responseCode,
            customerName = customerName,
            amount = amount,
            amountRaw = amountRaw,
            memo = memo,
            totalBytes = payload.size,
        )
    }

    /**
     * 멀티바이트 문자(EUC-KR 한글 2B)를 경계에서 절단하지 않고 정확히 [fixedLength] 바이트 배열로 인코딩한다.
     */
    fun encodeFixedBytes(
        value: String,
        fixedLength: Int,
        charset: Charset,
        padLeft: Boolean,
        padByte: Byte,
    ): ByteArray {
        val raw = fitBytesSafely(value, fixedLength, charset)
        val output = ByteArray(fixedLength) { padByte }
        if (padLeft) {
            raw.copyInto(output, destinationOffset = fixedLength - raw.size)
        } else {
            raw.copyInto(output, destinationOffset = 0)
        }
        return output
    }

    private fun fitBytesSafely(value: String, maxBytes: Int, charset: Charset): ByteArray {
        val full = value.toByteArray(charset)
        if (full.size <= maxBytes) return full

        val buffer = ByteArray(maxBytes)
        var written = 0
        for (ch in value) {
            val charBytes = ch.toString().toByteArray(charset)
            if (written + charBytes.size > maxBytes) break
            charBytes.copyInto(buffer, written)
            written += charBytes.size
        }
        return buffer.copyOf(written)
    }
}
