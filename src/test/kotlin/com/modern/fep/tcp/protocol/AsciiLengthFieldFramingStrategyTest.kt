package com.modern.fep.tcp.protocol

import com.modern.fep.tcp.exception.FepFrameException
import io.netty.buffer.ByteBuf
import io.netty.buffer.Unpooled
import io.netty.channel.embedded.EmbeddedChannel
import io.netty.handler.codec.CorruptedFrameException
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.nio.charset.StandardCharsets

class AsciiLengthFieldFramingStrategyTest {

    @Test
    fun `4바이트 ASCII 길이 헤더(헤더 미포함) 인코딩 및 디코딩이 정상 동작한다`() {
        val strategy = AsciiLengthFieldFramingStrategy(lengthFieldLength = 4, lengthIncludesHeader = false)
        val channel = EmbeddedChannel(strategy.createDecoder(), strategy.createEncoder())

        val payload = "TX0000000001HELLO".toByteArray(StandardCharsets.US_ASCII)
        channel.writeOutbound(payload)

        val encoded = channel.readOutbound<ByteBuf>()
        val wireText = encoded.toString(StandardCharsets.US_ASCII)
        assertEquals("0017TX0000000001HELLO", wireText)

        channel.writeInbound(encoded)
        val decoded = channel.readInbound<ByteArray>()
        assertArrayEquals(payload, decoded)
        assertNull(channel.readInbound<ByteArray>())
        channel.finishAndReleaseAll()
    }

    @Test
    fun `4바이트 ASCII 길이 헤더(헤더 포함) 인코딩 및 디코딩이 정상 동작한다`() {
        val strategy = AsciiLengthFieldFramingStrategy(lengthFieldLength = 4, lengthIncludesHeader = true)
        val channel = EmbeddedChannel(strategy.createDecoder(), strategy.createEncoder())

        val payload = "TX0000000002WORLD".toByteArray(StandardCharsets.US_ASCII)
        channel.writeOutbound(payload)

        val encoded = channel.readOutbound<ByteBuf>()
        val wireText = encoded.toString(StandardCharsets.US_ASCII)
        assertEquals("0021TX0000000002WORLD", wireText)

        channel.writeInbound(encoded)
        val decoded = channel.readInbound<ByteArray>()
        assertArrayEquals(payload, decoded)
        channel.finishAndReleaseAll()
    }

    @Test
    fun `패킷 분할(Half-Packet)로 1바이트씩 도착해도 완전한 전문으로 복원된다`() {
        val strategy = AsciiLengthFieldFramingStrategy()
        val channel = EmbeddedChannel(strategy.createDecoder())

        val wireBytes = "0016TX0000000003TEST".toByteArray(StandardCharsets.US_ASCII)
        for (i in 0 until wireBytes.size - 1) {
            channel.writeInbound(Unpooled.wrappedBuffer(byteArrayOf(wireBytes[i])))
            assertNull(channel.readInbound<ByteArray>(), "Incomplete frame should not emit at byte $i")
        }

        channel.writeInbound(Unpooled.wrappedBuffer(byteArrayOf(wireBytes.last())))
        val decoded = channel.readInbound<ByteArray>()
        assertEquals("TX0000000003TEST", String(decoded, StandardCharsets.US_ASCII))
        channel.finishAndReleaseAll()
    }

    @Test
    fun `패킷 병합(Sticky-Packet)으로 여러 전문이 한 번에 도착해도 순서대로 분리된다`() {
        val strategy = AsciiLengthFieldFramingStrategy()
        val channel = EmbeddedChannel(strategy.createDecoder())

        val combined = "0005FIRST0006SECOND0005THIRD".toByteArray(StandardCharsets.US_ASCII)
        channel.writeInbound(Unpooled.wrappedBuffer(combined))

        assertEquals("FIRST", String(channel.readInbound<ByteArray>(), StandardCharsets.US_ASCII))
        assertEquals("SECOND", String(channel.readInbound<ByteArray>(), StandardCharsets.US_ASCII))
        assertEquals("THIRD", String(channel.readInbound<ByteArray>(), StandardCharsets.US_ASCII))
        assertNull(channel.readInbound<ByteArray>())
        channel.finishAndReleaseAll()
    }

    @Test
    fun `길이 헤더에 숫자가 아닌 문자가 포함되면 CorruptedFrameException이 발생한다`() {
        val strategy = AsciiLengthFieldFramingStrategy()
        val channel = EmbeddedChannel(strategy.createDecoder())

        assertThrows<CorruptedFrameException> {
            channel.writeInbound(Unpooled.copiedBuffer("00A5HELLO", StandardCharsets.US_ASCII))
        }
        channel.finishAndReleaseAll()
    }

    @Test
    fun `최대 프레임 길이를 초과하는 인코딩 또는 디코딩은 예외를 발생시킨다`() {
        val strategy = AsciiLengthFieldFramingStrategy(maxFrameLength = 10)
        val channel = EmbeddedChannel(strategy.createDecoder(), strategy.createEncoder())

        assertThrows<Exception> {
            channel.writeOutbound("12345678901".toByteArray(StandardCharsets.US_ASCII))
        }.also { ex ->
            val rootCause = ex.cause ?: ex
            assertEquals(FepFrameException::class.java, rootCause::class.java)
        }

        assertThrows<CorruptedFrameException> {
            channel.writeInbound(Unpooled.copiedBuffer("001112345678901", StandardCharsets.US_ASCII))
        }
        channel.finishAndReleaseAll()
    }
}
