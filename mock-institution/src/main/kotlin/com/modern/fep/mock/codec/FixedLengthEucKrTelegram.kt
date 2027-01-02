package com.modern.fep.mock.codec

import java.nio.charset.Charset
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.time.ZoneId
import java.time.format.DateTimeFormatter

/**
 * `modern-fep`과 동일한 실무 금융권 표준 EUC-KR 고정길이 전문 레이아웃 헬퍼.
 *
 * - `[0..8)`   (8B) : `TOTAL_LENGTH` (ASCII 숫자, 좌측 `'0'` 패딩 — 8B 헤더 포함 전체 전문 길이)
 * - `[8..40)`  (32B): `GUID` (ASCII 32자리 날짜·시분초ms 기반 거래고유번호)
 * - `[40..48)` (8B) : `INTERFACE_ID` (ASCII, 우측 공백 패딩)
 * - `[48..52)` (4B) : `RESPONSE_CODE` (ASCII: `REQ `, `0000`, `9001`, `9999`)
 * - `[52..72)` (20B): `CUSTOMER_NAME` (EUC-KR, 우측 공백 패딩)
 * - `[72..84)` (12B): `AMOUNT` (ASCII 숫자, 좌측 `'0'` 패딩)
 * - `[84..)`   (가변): `MEMO` (EUC-KR)
 */
object FixedLengthEucKrTelegram {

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
    const val MIN_LENGTH = 84

    const val CODE_REQUEST = "REQ "
    const val CODE_SUCCESS = "0000"
    const val CODE_DECLINED = "9001"

    private const val ASCII_SPACE: Byte = 0x20
    private const val ASCII_ZERO: Byte = '0'.code.toByte()
    private val REQ_MARKER_BYTES = CODE_REQUEST.toByteArray(StandardCharsets.US_ASCII)

    data class DecodedFixedTelegram(
        val telegramLength: String,
        val guid: String,
        val interfaceId: String,
        val responseCode: String,
        val customerName: String,
        val amount: Long,
        val amountAtByte72: String,
        val memo: String,
        val totalBytes: Int,
    )

    /**
     * 날짜·시분초(ms) 기반 32자리 표준 GUID를 생성한다.
     * 포맷: `yyyyMMddHHmmssSSS`(17B) + `channelPrefix`(2B: `OB`/`VN`) + `bootTag`(4B) + `sequence`(9B) = 32B
     */
    fun generateGuid(
        channelPrefix: String,
        bootTag: String,
        sequence: Long,
        instant: Instant = Instant.now(),
    ): String {
        val ts = GUID_TIMESTAMP_FORMATTER.format(instant)
        val ch = channelPrefix.trim().uppercase().padEnd(2, 'X').substring(0, 2)
        val tag = bootTag.trim().uppercase().padEnd(4, '0').substring(0, 4)
        val seq = (Math.floorMod(sequence, 1_000_000_000L)).toString().padStart(9, '0')
        return "$ts$ch$tag$seq"
    }

    /**
     * 일반 텍스트/레거시 전문 본문 앞에 8바이트 전체 길이(`8 + body.size`)를 붙여 표준 프레이밍과 호환되게 감싼다.
     */
    fun wrapWithTotalLength(bodyWithoutLengthHeader: ByteArray): ByteArray {
        val totalSize = TOTAL_LENGTH_FIELD_LENGTH + bodyWithoutLengthHeader.size
        val lenBytes = encodeFixedBytes(
            totalSize.toString(),
            TOTAL_LENGTH_FIELD_LENGTH,
            StandardCharsets.US_ASCII,
            padLeft = true,
            padByte = ASCII_ZERO,
        )
        val out = ByteArray(totalSize)
        lenBytes.copyInto(out, 0)
        bodyWithoutLengthHeader.copyInto(out, TOTAL_LENGTH_FIELD_LENGTH)
        return out
    }

    fun isFixedLengthRequest(payload: ByteArray): Boolean {
        if (payload.size < MIN_LENGTH) return false
        for (i in 0 until RESPONSE_CODE_LENGTH) {
            if (payload[RESPONSE_CODE_OFFSET + i] != REQ_MARKER_BYTES[i]) return false
        }
        return true
    }

    fun extractGuid(payload: ByteArray): String =
        if (payload.size >= GUID_OFFSET + GUID_LENGTH) {
            String(payload, GUID_OFFSET, GUID_LENGTH, StandardCharsets.US_ASCII).trim()
        } else {
            ""
        }

    fun extractMemo(payload: ByteArray): String =
        if (payload.size > MEMO_OFFSET) {
            String(payload, MEMO_OFFSET, payload.size - MEMO_OFFSET, EUC_KR)
        } else {
            ""
        }

    fun encode(
        guid: String,
        interfaceId: String,
        responseCode: String = CODE_REQUEST,
        customerName: String,
        amount: Long,
        memo: String = "",
    ): ByteArray {
        require(amount >= 0L) { "amount must be >= 0" }
        val guidBytes = encodeFixedBytes(guid, GUID_LENGTH, StandardCharsets.US_ASCII, padLeft = false, padByte = ASCII_SPACE)
        val ifBytes = encodeFixedBytes(interfaceId, INTERFACE_ID_LENGTH, StandardCharsets.US_ASCII, padLeft = false, padByte = ASCII_SPACE)
        val codeBytes = encodeFixedBytes(responseCode, RESPONSE_CODE_LENGTH, StandardCharsets.US_ASCII, padLeft = false, padByte = ASCII_SPACE)
        val nameBytes = encodeFixedBytes(customerName, CUSTOMER_NAME_LENGTH, EUC_KR, padLeft = false, padByte = ASCII_SPACE)
        val amountBytes = encodeFixedBytes(amount.toString(), AMOUNT_LENGTH, StandardCharsets.US_ASCII, padLeft = true, padByte = ASCII_ZERO)
        val memoBytes = if (memo.isEmpty()) ByteArray(0) else memo.toByteArray(EUC_KR)

        val totalSize = MIN_LENGTH + memoBytes.size
        val lenBytes = encodeFixedBytes(
            totalSize.toString(),
            TOTAL_LENGTH_FIELD_LENGTH,
            StandardCharsets.US_ASCII,
            padLeft = true,
            padByte = ASCII_ZERO,
        )

        val out = ByteArray(totalSize)
        lenBytes.copyInto(out, TOTAL_LENGTH_OFFSET)
        guidBytes.copyInto(out, GUID_OFFSET)
        ifBytes.copyInto(out, INTERFACE_ID_OFFSET)
        codeBytes.copyInto(out, RESPONSE_CODE_OFFSET)
        nameBytes.copyInto(out, CUSTOMER_NAME_OFFSET)
        amountBytes.copyInto(out, AMOUNT_OFFSET)
        if (memoBytes.isNotEmpty()) {
            memoBytes.copyInto(out, MEMO_OFFSET)
        }
        return out
    }

    /**
     * 요청 원문 `ByteArray`에서 EUC-KR 개별부(`[52..84)`)를 문자열 변환 없이 바이트 그대로 복사하고
     * `[48..52)` 응답코드와 `[0..8)` 전체 전문 길이를 갱신해 응답 전문을 생성한다.
     */
    fun buildResponse(
        requestPayload: ByteArray,
        responseCode: String,
        memoOverride: String? = null,
    ): ByteArray {
        require(requestPayload.size >= MIN_LENGTH) { "Invalid fixed-length request size: ${requestPayload.size}" }
        val codeBytes = encodeFixedBytes(responseCode, RESPONSE_CODE_LENGTH, StandardCharsets.US_ASCII, padLeft = false, padByte = ASCII_SPACE)
        val memoBytes = if (memoOverride != null) {
            memoOverride.toByteArray(EUC_KR)
        } else {
            requestPayload.copyOfRange(MEMO_OFFSET, requestPayload.size)
        }

        val totalSize = MIN_LENGTH + memoBytes.size
        val lenBytes = encodeFixedBytes(
            totalSize.toString(),
            TOTAL_LENGTH_FIELD_LENGTH,
            StandardCharsets.US_ASCII,
            padLeft = true,
            padByte = ASCII_ZERO,
        )

        val out = ByteArray(totalSize)
        // [0..8) 새 전체 길이, [8..48) GUID + INTERFACE_ID, [52..84) CUSTOMER_NAME(EUC-KR) + AMOUNT 원형 그대로 보존
        lenBytes.copyInto(out, destinationOffset = TOTAL_LENGTH_OFFSET)
        requestPayload.copyInto(out, destinationOffset = GUID_OFFSET, startIndex = GUID_OFFSET, endIndex = RESPONSE_CODE_OFFSET)
        codeBytes.copyInto(out, destinationOffset = RESPONSE_CODE_OFFSET)
        requestPayload.copyInto(out, destinationOffset = CUSTOMER_NAME_OFFSET, startIndex = CUSTOMER_NAME_OFFSET, endIndex = MIN_LENGTH)
        if (memoBytes.isNotEmpty()) {
            memoBytes.copyInto(out, destinationOffset = MEMO_OFFSET)
        }
        return out
    }

    fun decodeOrNull(payload: ByteArray): DecodedFixedTelegram? {
        if (payload.size < MIN_LENGTH) return null
        val amountRaw = String(payload, AMOUNT_OFFSET, AMOUNT_LENGTH, StandardCharsets.US_ASCII)
        val amount = amountRaw.trim().toLongOrNull() ?: return null
        return DecodedFixedTelegram(
            telegramLength = String(payload, TOTAL_LENGTH_OFFSET, TOTAL_LENGTH_FIELD_LENGTH, StandardCharsets.US_ASCII),
            guid = String(payload, GUID_OFFSET, GUID_LENGTH, StandardCharsets.US_ASCII).trim(),
            interfaceId = String(payload, INTERFACE_ID_OFFSET, INTERFACE_ID_LENGTH, StandardCharsets.US_ASCII).trim(),
            responseCode = String(payload, RESPONSE_CODE_OFFSET, RESPONSE_CODE_LENGTH, StandardCharsets.US_ASCII).trim(),
            customerName = String(payload, CUSTOMER_NAME_OFFSET, CUSTOMER_NAME_LENGTH, EUC_KR).trimEnd(),
            amount = amount,
            amountAtByte72 = amountRaw,
            memo = extractMemo(payload),
            totalBytes = payload.size,
        )
    }

    private fun encodeFixedBytes(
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
