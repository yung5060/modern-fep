package com.modern.fep.mock.codec

import io.netty.buffer.ByteBuf
import io.netty.channel.ChannelHandlerContext
import io.netty.handler.codec.ByteToMessageDecoder
import io.netty.handler.codec.CorruptedFrameException
import io.netty.handler.codec.MessageToByteEncoder
import java.nio.charset.StandardCharsets

/**
 * `modern-fep`과 동일한 4바이트 ASCII 숫자 길이 헤더 프레이밍 디코더.
 */
class MockAsciiLengthFrameDecoder(
    private val lengthFieldLength: Int = 4,
    private val lengthIncludesHeader: Boolean = false,
    private val maxFrameLength: Int = 9999,
) : ByteToMessageDecoder() {

    override fun decode(ctx: ChannelHandlerContext, input: ByteBuf, out: MutableList<Any>) {
        if (input.readableBytes() < lengthFieldLength) return

        input.markReaderIndex()
        var parsedLength = 0
        for (i in 0 until lengthFieldLength) {
            val byte = input.readByte().toInt()
            if (byte !in '0'.code..'9'.code) {
                input.skipBytes(input.readableBytes())
                throw CorruptedFrameException("Non-digit byte in ASCII length header at index $i")
            }
            parsedLength = parsedLength * 10 + (byte - '0'.code)
        }

        val payloadLength = if (lengthIncludesHeader) parsedLength - lengthFieldLength else parsedLength
        if (payloadLength < 0 || payloadLength > maxFrameLength) {
            input.skipBytes(input.readableBytes())
            throw CorruptedFrameException("Invalid payload length $payloadLength (max=$maxFrameLength)")
        }

        if (input.readableBytes() < payloadLength) {
            input.resetReaderIndex()
            return
        }

        val payload = ByteArray(payloadLength)
        input.readBytes(payload)
        out.add(payload)
    }
}

/**
 * `modern-fep`과 동일한 4바이트 ASCII 숫자 길이 헤더 프레이밍 인코더.
 */
class MockAsciiLengthFrameEncoder(
    private val lengthFieldLength: Int = 4,
    private val lengthIncludesHeader: Boolean = false,
) : MessageToByteEncoder<ByteArray>() {

    override fun encode(ctx: ChannelHandlerContext, msg: ByteArray, out: ByteBuf) {
        val headerValue = if (lengthIncludesHeader) msg.size + lengthFieldLength else msg.size
        val headerBytes = headerValue.toString()
            .padStart(lengthFieldLength, '0')
            .toByteArray(StandardCharsets.US_ASCII)
        out.ensureWritable(headerBytes.size + msg.size)
        out.writeBytes(headerBytes)
        out.writeBytes(msg)
    }
}
