package com.modern.fep.logbridge

import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Test
import tools.jackson.module.kotlin.jsonMapper
import tools.jackson.module.kotlin.kotlinModule
import java.nio.charset.Charset
import java.nio.charset.StandardCharsets
import java.util.Base64

class TxLogEnvelopeMapperTest {

    private val eucKr: Charset = Charset.forName("EUC-KR")
    private val objectMapper = jsonMapper { addModule(kotlinModule()) }

    @Test
    fun `52바이트 공통부만 슬라이싱하고 EUC-KR 본문 바이트를 Base64 원형 그대로 보존하며 JSONEachRow로 직렬화한다`() {
        val guid = "20270102160000123OBBRG0000000001"
        val raw = buildFixedEucKrTelegram(
            guid = guid,
            interfaceId = "CARD_AUT",
            responseCode = "0000",
            customerName = "홍길동",
            amount = 50_000L,
            memo = "브릿지원문보존",
        )

        val envelope = TxLogEnvelopeMapper.fromRawBytes(
            rawPayload = raw,
            direction = "OUTBOUND_RES",
            headerGuid = guid,
            channelId = "ch-01",
            eventTimeMs = 1_700_000_000_123L,
            ingestedTimeMs = 1_700_000_000_130L,
            elapsedMs = 14L,
        )

        assertEquals(guid, envelope.guid)
        assertEquals("CARD_AUT", envelope.interfaceId)
        assertEquals("0000", envelope.responseCode)
        assertEquals("OUTBOUND_RES", envelope.direction)
        assertEquals("ch-01", envelope.channelId)
        assertEquals(14L, envelope.elapsedMs)
        assertEquals(raw.size, envelope.payloadSize)

        // Base64 복원 시 8B 길이필드 + 32B GUID + EUC-KR 원문 바이트 오프셋이 1바이트도 밀리지 않아야 한다
        val decodedBytes = Base64.getDecoder().decode(envelope.rawPayloadB64)
        assertArrayEquals(raw, decodedBytes)
        assertEquals(raw.size.toString().padStart(8, '0'), String(decodedBytes, 0, 8, StandardCharsets.US_ASCII))
        assertEquals(guid, String(decodedBytes, 8, 32, StandardCharsets.US_ASCII))
        assertEquals("홍길동", String(decodedBytes, 52, 20, eucKr).trimEnd())
        assertEquals("000000050000", String(decodedBytes, 72, 12, StandardCharsets.US_ASCII))
        assertEquals("브릿지원문보존", String(decodedBytes, 84, decodedBytes.size - 84, eucKr))

        // 단일 라인 JSONEachRow + snake_case 필드명 확인
        val json = String(objectMapper.writeValueAsBytes(envelope), StandardCharsets.UTF_8)
        assertFalse(json.contains('\n'), "JSONEachRow must be a single line without newlines")
        val tree = objectMapper.readTree(json)
        assertEquals(1_700_000_000_123L, tree["event_time_ms"].asLong())
        assertEquals(1_700_000_000_130L, tree["ingested_time_ms"].asLong())
        assertEquals(guid, tree["guid"].asString())
        assertEquals("CARD_AUT", tree["interface_id"].asString())
        assertEquals("0000", tree["response_code"].asString())
        assertEquals("OUTBOUND_RES", tree["direction"].asString())
        assertEquals("ch-01", tree["channel_id"].asString())
        assertEquals(14L, tree["elapsed_ms"].asLong())
        assertEquals(raw.size, tree["payload_size"].asInt())
        assertEquals(envelope.rawPayloadB64, tree["raw_payload_b64"].asString())
    }

    @Test
    fun `52바이트 미만 짧은 전문이나 레거시 포맷도 예외 없이 원문 바이트를 보존한다`() {
        val shortRaw = "SHORT1234567OK".toByteArray(StandardCharsets.US_ASCII)

        val envelope = TxLogEnvelopeMapper.fromRawBytes(
            rawPayload = shortRaw,
            direction = "INBOUND_REQ",
        )

        assertEquals("SHORT1234567", envelope.guid)
        assertEquals("", envelope.interfaceId)
        assertEquals("", envelope.responseCode)
        assertEquals(-1L, envelope.elapsedMs)
        assertEquals(shortRaw.size, envelope.payloadSize)
        assertArrayEquals(shortRaw, Base64.getDecoder().decode(envelope.rawPayloadB64))
    }

    private fun buildFixedEucKrTelegram(
        guid: String,
        interfaceId: String,
        responseCode: String,
        customerName: String,
        amount: Long,
        memo: String,
    ): ByteArray {
        val memoBytes = memo.toByteArray(eucKr)
        val totalSize = 84 + memoBytes.size
        val result = ByteArray(totalSize) { 0x20 }
        totalSize.toString().padStart(8, '0').toByteArray(StandardCharsets.US_ASCII).copyInto(result, 0)
        guid.toByteArray(StandardCharsets.US_ASCII).copyInto(result, 8)
        interfaceId.toByteArray(StandardCharsets.US_ASCII).copyInto(result, 40)
        responseCode.toByteArray(StandardCharsets.US_ASCII).copyInto(result, 48)
        customerName.toByteArray(eucKr).copyInto(result, 52)
        amount.toString().padStart(12, '0').toByteArray(StandardCharsets.US_ASCII).copyInto(result, 72)
        memoBytes.copyInto(result, 84)
        return result
    }
}
