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
    fun `4바이트 ASCII 길이 헤더 인코딩 및 분할-병합 디코딩이 정상 동작한다`() {
        val channel = EmbeddedChannel(MockAsciiLengthFrameDecoder(), MockAsciiLengthFrameEncoder())

        channel.writeOutbound("TX0000000001TEST".toByteArray(StandardCharsets.US_ASCII))
        val encoded = channel.readOutbound<ByteBuf>()
        assertEquals("0016TX0000000001TEST", encoded.toString(StandardCharsets.US_ASCII))

        // 패킷 병합(Sticky-Packet) 디코딩
        channel.writeInbound(Unpooled.copiedBuffer("0004PING0004PONG", StandardCharsets.US_ASCII))
        assertEquals("PING", String(channel.readInbound<ByteArray>(), StandardCharsets.US_ASCII))
        assertEquals("PONG", String(channel.readInbound<ByteArray>(), StandardCharsets.US_ASCII))
        assertNull(channel.readInbound<ByteArray>())

        encoded.release()
        channel.finishAndReleaseAll()
    }
}
