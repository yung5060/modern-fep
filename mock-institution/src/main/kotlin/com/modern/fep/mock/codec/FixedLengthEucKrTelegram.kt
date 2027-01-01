package com.modern.fep.mock.codec

import java.nio.charset.Charset
import java.nio.charset.StandardCharsets

/**
 * `modern-fep`과 동일한 PoC용 금융 EUC-KR 고정길이 전문 레이아웃 헬퍼.
 *
 * - `[0..12)`  (12B): `GUID` (ASCII)
 * - `[12..20)` (8B) : `INTERFACE_ID` (ASCII, 우측 공백 패딩)
 * - `[20..24)` (4B) : `RESPONSE_CODE` (ASCII: `REQ `, `0000`, `9001`, `9999`)
 * - `[24..44)` (20B): `CUSTOMER_NAME` (EUC-KR, 우측 공백 패딩)
 * - `[44..56)` (12B): `AMOUNT` (ASCII 숫자, 좌측 `'0'` 패딩)
 * - `[56..)`   (가변): `MEMO` (EUC-KR)
 */
object FixedLengthEucKrTelegram {

    val EUC_KR: Charset = Charset.forName("EUC-KR")

    const val GUID_OFFSET = 0
    const val GUID_LENGTH = 12
    const val INTERFACE_ID_OFFSET = 12
    const val INTERFACE_ID_LENGTH = 8
    const val RESPONSE_CODE_OFFSET = 20
    const val RESPONSE_CODE_LENGTH = 4
    const val CUSTOMER_NAME_OFFSET = 24
    const val CUSTOMER_NAME_LENGTH = 20
    const val AMOUNT_OFFSET = 44
    const val AMOUNT_LENGTH = 12
    const val MEMO_OFFSET = 56
    const val MIN_LENGTH = 56

    const val CODE_REQUEST = "REQ "
    const val CODE_SUCCESS = "0000"
    const val CODE_DECLINED = "9001"

    private const val ASCII_SPACE: Byte = 0x20
    private const val ASCII_ZERO: Byte = '0'.code.toByte()
    private val REQ_MARKER_BYTES = CODE_REQUEST.toByteArray(StandardCharsets.US_ASCII)

    data class DecodedFixedTelegram(
        val guid: String,
        val interfaceId: String,
        val responseCode: String,
        val customerName: String,
        val amount: Long,
        val amountAtByte44: String,
        val memo: String,
        val totalBytes: Int,
    )

    fun isFixedLengthRequest(payload: ByteArray): Boolean {
        if (payload.size < MIN_LENGTH) return false
        for (i in 0 until RESPONSE_CODE_LENGTH) {
            if (payload[RESPONSE_CODE_OFFSET + i] != REQ_MARKER_BYTES[i]) return false
        }
        return true
    }

    fun extractGuid(payload: ByteArray): String =
        if (payload.size >= GUID_LENGTH) {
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

        val out = ByteArray(MIN_LENGTH + memoBytes.size)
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
     * 요청 원문 `ByteArray`에서 EUC-KR 개별부(`[24..56)`)를 문자열 변환 없이 바이트 그대로 복사하고
     * `[20..24)` 응답코드만 덮어써 응답 전문을 생성한다.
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

        val out = ByteArray(MIN_LENGTH + memoBytes.size)
        // [0..20) GUID + INTERFACE_ID, [24..56) CUSTOMER_NAME(EUC-KR) + AMOUNT 바이트 원형 그대로 보존
        requestPayload.copyInto(out, destinationOffset = 0, startIndex = 0, endIndex = RESPONSE_CODE_OFFSET)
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
            guid = String(payload, GUID_OFFSET, GUID_LENGTH, StandardCharsets.US_ASCII).trim(),
            interfaceId = String(payload, INTERFACE_ID_OFFSET, INTERFACE_ID_LENGTH, StandardCharsets.US_ASCII).trim(),
            responseCode = String(payload, RESPONSE_CODE_OFFSET, RESPONSE_CODE_LENGTH, StandardCharsets.US_ASCII).trim(),
            customerName = String(payload, CUSTOMER_NAME_OFFSET, CUSTOMER_NAME_LENGTH, EUC_KR).trimEnd(),
            amount = amount,
            amountAtByte44 = amountRaw,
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
