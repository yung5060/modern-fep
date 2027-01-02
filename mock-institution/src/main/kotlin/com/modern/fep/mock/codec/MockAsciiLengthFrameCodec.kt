package com.modern.fep.mock.codec

import io.netty.buffer.ByteBuf
import io.netty.channel.ChannelHandlerContext
import io.netty.handler.codec.ByteToMessageDecoder
import io.netty.handler.codec.CorruptedFrameException
import io.netty.handler.codec.MessageToByteEncoder
import java.nio.charset.StandardCharsets

/**
 * `modern-fep`과 동일한 8바이트 ASCII 숫자 길이 헤더 프레이밍 디코더.
 *
 * 기본값(`lengthFieldLength=8, lengthIncludesHeader=true, stripLengthHeader=false`):
 * 실무 금융 표준전문과 동일하게 `[0..8)` 8바이트 전체 전문 길이 필드를 제거하지 않고 원문 바이트에 보존한다.
 */
class MockAsciiLengthFrameDecoder(
    private val lengthFieldLength: Int = DEFAULT_LENGTH_FIELD_LENGTH,
    private val lengthIncludesHeader: Boolean = DEFAULT_LENGTH_INCLUDES_HEADER,
    private val stripLengthHeader: Boolean = DEFAULT_STRIP_LENGTH_HEADER,
    private val maxFrameLength: Int = defaultMaxFrameLength(lengthFieldLength, lengthIncludesHeader, stripLengthHeader),
) : ByteToMessageDecoder() {

    companion object {
        const val DEFAULT_LENGTH_FIELD_LENGTH: Int = 8
        const val DEFAULT_LENGTH_INCLUDES_HEADER: Boolean = true
        const val DEFAULT_STRIP_LENGTH_HEADER: Boolean = false
        private const val DEFAULT_SAFE_MAX_FRAME_BYTES: Int = 10 * 1024 * 1024 // 10 MiB

        fun defaultMaxFrameLength(
            lengthFieldLength: Int,
            lengthIncludesHeader: Boolean,
            stripLengthHeader: Boolean = DEFAULT_STRIP_LENGTH_HEADER,
        ): Int {
            var maxDigits = 1L
            repeat(lengthFieldLength.coerceIn(1, 9)) { maxDigits *= 10L }
            val maxEncoded = maxDigits - 1L
            val maxPossible = when {
                stripLengthHeader && lengthIncludesHeader -> maxEncoded - lengthFieldLength.toLong()
                !stripLengthHeader && !lengthIncludesHeader -> maxEncoded + lengthFieldLength.toLong()
                else -> maxEncoded
            }
                .coerceAtLeast(1L)
                .coerceAtMost(Int.MAX_VALUE.toLong())
                .toInt()
            return minOf(DEFAULT_SAFE_MAX_FRAME_BYTES, maxPossible)
        }

        fun hasEmbeddedLengthHeader(
            msg: ByteArray,
            lengthFieldLength: Int,
            lengthIncludesHeader: Boolean,
        ): Boolean {
            if (msg.size < lengthFieldLength) return false
            var parsed = 0
            for (i in 0 until lengthFieldLength) {
                val b = msg[i].toInt()
                if (b !in '0'.code..'9'.code) return false
                parsed = parsed * 10 + (b - '0'.code)
            }
            val expected = if (lengthIncludesHeader) msg.size else msg.size - lengthFieldLength
            return parsed == expected
        }

        fun matchesHeartbeatPayload(incoming: ByteArray, expected: ByteArray): Boolean {
            if (incoming.contentEquals(expected)) return true
            val prefixLen = incoming.size - expected.size
            if (prefixLen !in 1..9) return false
            for (i in expected.indices) {
                if (incoming[prefixLen + i] != expected[i]) return false
            }
            var parsed = 0
            for (i in 0 until prefixLen) {
                val b = incoming[i].toInt()
                if (b !in '0'.code..'9'.code) return false
                parsed = parsed * 10 + (b - '0'.code)
            }
            return parsed == incoming.size || parsed == expected.size
        }
    }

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

        val bodyLength = if (lengthIncludesHeader) parsedLength - lengthFieldLength else parsedLength
        val outputLength = if (stripLengthHeader) bodyLength else lengthFieldLength + bodyLength
        if (bodyLength < 0 || outputLength > maxFrameLength) {
            input.skipBytes(input.readableBytes())
            throw CorruptedFrameException("Invalid frame length (body=$bodyLength, output=$outputLength, max=$maxFrameLength)")
        }

        if (input.readableBytes() < bodyLength) {
            input.resetReaderIndex()
            return
        }

        if (stripLengthHeader) {
            val payload = ByteArray(bodyLength)
            input.readBytes(payload)
            out.add(payload)
        } else {
            input.resetReaderIndex()
            val fullFrame = ByteArray(outputLength)
            input.readBytes(fullFrame)
            out.add(fullFrame)
        }
    }
}

/**
 * `modern-fep`과 동일한 8바이트 ASCII 숫자 길이 헤더 프레이밍 인코더.
 *
 * `stripLengthHeader = false` 모드에서 페이로드가 이미 일치하는 8바이트 ASCII 길이 헤더로 시작하면
 * 중복 부착하지 않고 그대로 전송하며, `PING`/`PONG` 등 제어 프레임에는 자동으로 길이 헤더를 부착한다.
 */
class MockAsciiLengthFrameEncoder(
    private val lengthFieldLength: Int = MockAsciiLengthFrameDecoder.DEFAULT_LENGTH_FIELD_LENGTH,
    private val lengthIncludesHeader: Boolean = MockAsciiLengthFrameDecoder.DEFAULT_LENGTH_INCLUDES_HEADER,
    private val stripLengthHeader: Boolean = MockAsciiLengthFrameDecoder.DEFAULT_STRIP_LENGTH_HEADER,
) : MessageToByteEncoder<ByteArray>() {

    override fun encode(ctx: ChannelHandlerContext, msg: ByteArray, out: ByteBuf) {
        if (!stripLengthHeader && MockAsciiLengthFrameDecoder.hasEmbeddedLengthHeader(msg, lengthFieldLength, lengthIncludesHeader)) {
            out.ensureWritable(msg.size)
            out.writeBytes(msg)
            return
        }
        val headerValue = if (lengthIncludesHeader) msg.size + lengthFieldLength else msg.size
        val headerBytes = headerValue.toString()
            .padStart(lengthFieldLength, '0')
            .toByteArray(StandardCharsets.US_ASCII)
        out.ensureWritable(headerBytes.size + msg.size)
        out.writeBytes(headerBytes)
        out.writeBytes(msg)
    }
}
