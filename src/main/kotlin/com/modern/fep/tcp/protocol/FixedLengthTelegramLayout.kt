package com.modern.fep.tcp.protocol

import java.nio.charset.Charset
import java.nio.charset.StandardCharsets

/**
 * PoC용 금융 EUC-KR 고정길이 전문 레이아웃 규격 및 바이트 단위 인코딩/슬라이싱 유틸리티.
 *
 * 프레이밍 4바이트 ASCII 길이 헤더를 제외한 순수 전문 페이로드(`ByteArray`) 기준:
 * - `[0..12)`  (12B): `GUID`          — ASCII, 우측 공백/0 패딩 (기존 [FixedOffsetCorrelationIdExtractor] 100% 호환)
 * - `[12..20)` (8B) : `INTERFACE_ID`  — ASCII, 우측 공백(`0x20`) 패딩 (예: `CARD_AUT`, `BANK_TRF`)
 * - `[20..24)` (4B) : `RESPONSE_CODE` — ASCII, 우측 공백 패딩 (`REQ `, `0000`, `9001`, `9999`)
 * - `[24..44)` (20B): `CUSTOMER_NAME` — **EUC-KR** (한글 2B/자), 우측 공백(`0x20`) 패딩
 * - `[44..56)` (12B): `AMOUNT`        — ASCII 숫자, 좌측 `'0'` 패딩 (예: `000000050000`)
 * - `[56..)`   (가변): `MEMO`          — **EUC-KR** 가변 개별부 원문
 */
object FixedLengthTelegramLayout {

    val EUC_KR: Charset = Charset.forName("EUC-KR")

    const val GUID_OFFSET = 0
    const val GUID_LENGTH = 12

    const val INTERFACE_ID_OFFSET = 12
    const val INTERFACE_ID_LENGTH = 8

    const val RESPONSE_CODE_OFFSET = 20
    const val RESPONSE_CODE_LENGTH = 4

    const val COMMON_HEADER_LENGTH = 24

    const val CUSTOMER_NAME_OFFSET = 24
    const val CUSTOMER_NAME_LENGTH = 20

    const val AMOUNT_OFFSET = 44
    const val AMOUNT_LENGTH = 12

    const val MEMO_OFFSET = 56
    const val MIN_FIXED_BODY_LENGTH = 56

    const val CODE_REQUEST = "REQ "
    const val CODE_SUCCESS = "0000"
    const val CODE_DECLINED = "9001"
    const val CODE_TIMEOUT = "9999"

    private const val ASCII_SPACE: Byte = 0x20
    private const val ASCII_ZERO: Byte = '0'.code.toByte()

    data class CommonHeader(
        val guid: String,
        val interfaceId: String,
        val responseCode: String,
    )

    data class FixedTelegramView(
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
     * EUC-KR 바이트 오프셋 규격에 맞춰 고정길이 전문 `ByteArray`를 생성한다.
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

        val result = ByteArray(MIN_FIXED_BODY_LENGTH + memoBytes.size)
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
     * 요청 원문 바이트의 `[24..)` EUC-KR 개별부를 단 1바이트도 건드리지 않고
     * 공통부 응답코드(`[20..24)`)만 교체한 응답 전문 `ByteArray`를 생성한다.
     */
    fun buildResponse(requestPayload: ByteArray, responseCode: String): ByteArray {
        require(requestPayload.size >= COMMON_HEADER_LENGTH) {
            "Payload length ${requestPayload.size} is shorter than common header length $COMMON_HEADER_LENGTH"
        }
        val response = requestPayload.copyOf()
        val codeBytes = encodeFixedBytes(
            value = responseCode,
            fixedLength = RESPONSE_CODE_LENGTH,
            charset = StandardCharsets.US_ASCII,
            padLeft = false,
            padByte = ASCII_SPACE,
        )
        codeBytes.copyInto(response, RESPONSE_CODE_OFFSET)
        return response
    }

    /**
     * 원문 `ByteArray`를 String 변환 없이 앞 24바이트 공통부만 안전하게 슬라이싱한다.
     * 24바이트 미만 짧은 전문이면 `null`을 반환한다.
     */
    fun extractCommonHeaderOrNull(payload: ByteArray): CommonHeader? {
        if (payload.size < COMMON_HEADER_LENGTH) return null
        return CommonHeader(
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
