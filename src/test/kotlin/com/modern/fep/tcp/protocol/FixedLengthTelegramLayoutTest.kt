package com.modern.fep.tcp.protocol

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import java.nio.charset.StandardCharsets

class FixedLengthTelegramLayoutTest {

    @Test
    fun `EUC-KR 한글 개별부가 포함되어도 바이트 오프셋이 정확히 유지된다`() {
        val payload = FixedLengthTelegramLayout.encode(
            guid = "TX0000000001",
            interfaceId = "CARD_AUT",
            responseCode = FixedLengthTelegramLayout.CODE_REQUEST,
            customerName = "홍길동",
            amount = 50_000L,
            memo = "신한카드 체크승인",
        )

        // "홍길동"은 EUC-KR 6바이트(한글 2B*3) + 공백 14바이트 = 20바이트, "신한카드 체크승인" = 8*2 + 1 = 17바이트
        assertEquals(56 + 17, payload.size)

        // 기존 FixedOffsetCorrelationIdExtractor(0, 12)와 100% 호환
        val extractor = FixedOffsetCorrelationIdExtractor()
        assertEquals("TX0000000001", extractor.extract(payload))

        // 정확히 바이트 오프셋 44..56 위치에 AMOUNT가 존재해야 함 (UTF-8로 깨졌으면 3바이트 밀림)
        val rawAmountAtExactOffset = String(
            payload,
            FixedLengthTelegramLayout.AMOUNT_OFFSET,
            FixedLengthTelegramLayout.AMOUNT_LENGTH,
            StandardCharsets.US_ASCII,
        )
        assertEquals("000000050000", rawAmountAtExactOffset)

        // UTF-8 문자열 길이는 3바이트/한글이므로 EUC-KR 바이트와 다름을 명시적으로 확인
        assertNotEquals("홍길동".toByteArray(StandardCharsets.UTF_8).size, "홍길동".toByteArray(FixedLengthTelegramLayout.EUC_KR).size)

        val decoded = FixedLengthTelegramLayout.decode(payload)
        assertEquals("TX0000000001", decoded.guid)
        assertEquals("CARD_AUT", decoded.interfaceId)
        assertEquals("REQ", decoded.responseCode)
        assertEquals("홍길동", decoded.customerName)
        assertEquals(50_000L, decoded.amount)
        assertEquals("000000050000", decoded.amountRaw)
        assertEquals("신한카드 체크승인", decoded.memo)
    }

    @Test
    fun `20바이트를 초과하는 EUC-KR 한글 고객명은 멀티바이트 문자가 깨지지 않게 안전 절단된다`() {
        // 11글자 한글 = 22바이트 -> 최대 20바이트(10글자)로 깔끔히 절단되어야 함
        val longKoreanName = "가나다라마바사아자차카"
        val payload = FixedLengthTelegramLayout.encode(
            guid = "TX0000000002",
            interfaceId = "BANK_TRF",
            responseCode = FixedLengthTelegramLayout.CODE_SUCCESS,
            customerName = longKoreanName,
            amount = 1_234_567L,
        )

        assertEquals(FixedLengthTelegramLayout.MIN_FIXED_BODY_LENGTH, payload.size)
        val decoded = FixedLengthTelegramLayout.decode(payload)
        assertEquals("가나다라마바사아자차", decoded.customerName)
        assertEquals(1_234_567L, decoded.amount)
    }

    @Test
    fun `24바이트 미만 짧은 전문은 공통부 추출 시 예외 대신 null을 반환한다`() {
        val shortPayload = "TX0000000003SHORT".toByteArray(StandardCharsets.US_ASCII)
        assertNull(FixedLengthTelegramLayout.extractCommonHeaderOrNull(shortPayload))
    }
}
