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
    fun `4바이트 ASCII 길이 헤더(헤더 미포함, strip=true) 인코딩 및 디코딩이 정상 동작한다`() {
        val strategy = AsciiLengthFieldFramingStrategy(
            lengthFieldLength = 4,
            lengthIncludesHeader = false,
            stripLengthHeader = true,
        )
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
    fun `4바이트 ASCII 길이 헤더(헤더 포함, strip=true) 인코딩 및 디코딩이 정상 동작한다`() {
        val strategy = AsciiLengthFieldFramingStrategy(
            lengthFieldLength = 4,
            lengthIncludesHeader = true,
            stripLengthHeader = true,
        )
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
    fun `기본 실무 표준모드(8B 길이 포함·원문 보존)는 이중 헤더 없이 원문을 그대로 송수신한다`() {
        val strategy = AsciiLengthFieldFramingStrategy()
        val channel = EmbeddedChannel(strategy.createDecoder(), strategy.createEncoder())

        val standardTelegram = FixedLengthTelegramLayout.encode(
            guid = "20270102160000123OBF5T0000000001",
            interfaceId = "BANK_TRF",
            customerName = "홍길동",
            amount = 50_000L,
            memo = "실무표준전문",
        )
        channel.writeOutbound(standardTelegram)

        val encoded = channel.readOutbound<ByteBuf>()
        assertEquals(standardTelegram.size, encoded.readableBytes(), "Must not double-prepend length header")

        channel.writeInbound(encoded)
        val decoded = channel.readInbound<ByteArray>()
        assertArrayEquals(standardTelegram, decoded)
        channel.finishAndReleaseAll()
    }

    @Test
    fun `패킷 분할(Half-Packet)로 1바이트씩 도착해도 8B 길이 포함 전문으로 복원된다`() {
        val strategy = AsciiLengthFieldFramingStrategy()
        val channel = EmbeddedChannel(strategy.createDecoder())

        val wireBytes = "00000024TX0000000003TEST".toByteArray(StandardCharsets.US_ASCII)
        for (i in 0 until wireBytes.size - 1) {
            channel.writeInbound(Unpooled.wrappedBuffer(byteArrayOf(wireBytes[i])))
            assertNull(channel.readInbound<ByteArray>(), "Incomplete frame should not emit at byte $i")
        }

        channel.writeInbound(Unpooled.wrappedBuffer(byteArrayOf(wireBytes.last())))
        val decoded = channel.readInbound<ByteArray>()
        assertEquals("00000024TX0000000003TEST", String(decoded, StandardCharsets.US_ASCII))
        channel.finishAndReleaseAll()
    }

    @Test
    fun `패킷 병합(Sticky-Packet)으로 여러 전문이 한 번에 도착해도 순서대로 분리된다`() {
        val strategy = AsciiLengthFieldFramingStrategy()
        val channel = EmbeddedChannel(strategy.createDecoder())

        val combined = "00000013FIRST00000014SECOND00000013THIRD".toByteArray(StandardCharsets.US_ASCII)
        channel.writeInbound(Unpooled.wrappedBuffer(combined))

        assertEquals("00000013FIRST", String(channel.readInbound<ByteArray>(), StandardCharsets.US_ASCII))
        assertEquals("00000014SECOND", String(channel.readInbound<ByteArray>(), StandardCharsets.US_ASCII))
        assertEquals("00000013THIRD", String(channel.readInbound<ByteArray>(), StandardCharsets.US_ASCII))
        assertNull(channel.readInbound<ByteArray>())
        channel.finishAndReleaseAll()
    }

    @Test
    fun `길이 헤더에 숫자가 아닌 문자가 포함되면 CorruptedFrameException이 발생한다`() {
        val strategy = AsciiLengthFieldFramingStrategy()
        val channel = EmbeddedChannel(strategy.createDecoder())

        assertThrows<CorruptedFrameException> {
            channel.writeInbound(Unpooled.copiedBuffer("000000A5HELLO", StandardCharsets.US_ASCII))
        }
        channel.finishAndReleaseAll()
    }

    @Test
    fun `최대 프레임 길이를 초과하는 인코딩 또는 디코딩은 예외를 발생시킨다`() {
        val strategy = AsciiLengthFieldFramingStrategy(maxFrameLength = 18)
        val channel = EmbeddedChannel(strategy.createDecoder(), strategy.createEncoder())

        assertThrows<Exception> {
            channel.writeOutbound("12345678901".toByteArray(StandardCharsets.US_ASCII)) // 8 + 11 = 19 > 18
        }.also { ex ->
            val rootCause = ex.cause ?: ex
            assertEquals(FepFrameException::class.java, rootCause::class.java)
        }

        assertThrows<CorruptedFrameException> {
            channel.writeInbound(Unpooled.copiedBuffer("0000001912345678901", StandardCharsets.US_ASCII))
        }
        channel.finishAndReleaseAll()
    }

    @Test
    fun `기본 8바이트 ASCII 길이 헤더로 4MB 대용량 표준전문을 인코딩 및 디코딩할 수 있다`() {
        val strategy = AsciiLengthFieldFramingStrategy(maxFrameLength = 10 * 1024 * 1024)
        val channel = EmbeddedChannel(strategy.createDecoder(), strategy.createEncoder())

        val totalSize = 4 * 1024 * 1024
        val fourMb = ByteArray(totalSize) { (it % 26 + 'A'.code).toByte() }
        totalSize.toString().padStart(8, '0').toByteArray(StandardCharsets.US_ASCII).copyInto(fourMb, 0)
        channel.writeOutbound(fourMb)

        val encoded = channel.readOutbound<ByteBuf>()
        assertEquals(totalSize, encoded.readableBytes())
        val header = ByteArray(8)
        encoded.getBytes(0, header)
        assertEquals("04194304", String(header, StandardCharsets.US_ASCII))

        channel.writeInbound(encoded)
        val decoded = channel.readInbound<ByteArray>()
        assertArrayEquals(fourMb, decoded)
        assertNull(channel.readInbound<ByteArray>())
        channel.finishAndReleaseAll()
    }
}
