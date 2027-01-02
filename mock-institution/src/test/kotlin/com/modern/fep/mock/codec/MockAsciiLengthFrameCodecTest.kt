package com.modern.fep.mock.codec

import io.netty.buffer.ByteBuf
import io.netty.buffer.Unpooled
import io.netty.channel.embedded.EmbeddedChannel
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import java.nio.charset.StandardCharsets

class MockAsciiLengthFrameCodecTest {

    @Test
    fun `기본 8바이트 ASCII 길이 헤더(원문 보존) 인코딩 및 분할-병합 디코딩이 정상 동작한다`() {
        val channel = EmbeddedChannel(MockAsciiLengthFrameDecoder(), MockAsciiLengthFrameEncoder())

        // 이미 8B 전체 길이가 포함된 표준전문은 이중 헤더 없이 그대로 송신
        val std = FixedLengthEucKrTelegram.encode(
            guid = FixedLengthEucKrTelegram.generateGuid("VN", "T001", 1L),
            interfaceId = "CARD_AUT",
            customerName = "홍길동",
            amount = 10_000L,
            memo = "TEST",
        )
        channel.writeOutbound(std)
        val encodedStd = channel.readOutbound<ByteBuf>()
        assertEquals(std.size, encodedStd.readableBytes())
        encodedStd.release()

        // 길이 헤더가 없는 Heartbeat(PING)에는 자동으로 8B 전체 길이(12) 부착
        channel.writeOutbound("PING".toByteArray(StandardCharsets.US_ASCII))
        val encodedPing = channel.readOutbound<ByteBuf>()
        assertEquals("00000012PING", encodedPing.toString(StandardCharsets.US_ASCII))
        encodedPing.release()

        // 패킷 병합(Sticky-Packet) 디코딩 시 앞 8B 길이 필드 원문 보존
        channel.writeInbound(Unpooled.copiedBuffer("00000012PING00000012PONG", StandardCharsets.US_ASCII))
        assertEquals("00000012PING", String(channel.readInbound<ByteArray>(), StandardCharsets.US_ASCII))
        assertEquals("00000012PONG", String(channel.readInbound<ByteArray>(), StandardCharsets.US_ASCII))
        assertNull(channel.readInbound<ByteArray>())

        channel.finishAndReleaseAll()
    }
}
