package com.modern.fep.tcp.protocol

import com.modern.fep.tcp.exception.FepFrameException
import io.netty.buffer.ByteBuf
import io.netty.channel.ChannelHandlerContext
import io.netty.channel.ChannelInboundHandler
import io.netty.channel.ChannelOutboundHandler
import io.netty.handler.codec.ByteToMessageDecoder
import io.netty.handler.codec.CorruptedFrameException
import io.netty.handler.codec.MessageToByteEncoder
import java.nio.charset.StandardCharsets

/**
 * 금융권 FEP 표준전문 ASCII 숫자 길이 헤더 기반 프레이밍 전략.
 *
 * 기본값(실무 금융 표준전문 방식):
 * - `lengthFieldLength = 8`, `lengthIncludesHeader = true`, `stripLengthHeader = false`
 * - 전문의 첫 번째 필드(`[0..8)`)가 **8바이트 ASCII 전체 전문 길이**이며,
 *   디코딩 시 길이 필드를 제거하지 않고 원문 바이트 그대로 애플리케이션/JMS/로그 계층으로 전달한다.
 * - 송신 시 페이로드 앞 8바이트가 이미 자신의 길이와 일치하는 ASCII 숫자 헤더이면 중복 부착하지 않고 그대로 전송하며,
 *   Heartbeat(`PING`/`PONG`) 등 길이 헤더가 없는 짧은 제어 전문에는 자동으로 8바이트 길이 헤더를 부착한다.
 *
 * `stripLengthHeader = true`로 설정하면 기존처럼 디코딩 시 길이 헤더를 제거하고 송신 시 항상 길이 헤더를 부착한다.
 *
 * TCP 패킷 분할(Half-Packet)과 패킷 병합(Sticky-Packet)을 Netty [ByteToMessageDecoder]로 안전하게 처리한다.
 *
 * @property lengthFieldLength ASCII 숫자 길이 헤더의 바이트 수 (기본 8바이트, 1..9 범위)
 * @property lengthIncludesHeader 길이 필드 값에 길이 헤더 자체의 바이트 수를 포함하는지 여부 (기본 true)
 * @property maxFrameLength 허용할 최대 프레임(또는 본문) 바이트 크기
 * @property stripLengthHeader 디코딩 시 길이 헤더를 제거할지 여부 (기본 false — 원문 앞 8B 길이 필드 보존)
 */
class AsciiLengthFieldFramingStrategy(
    val lengthFieldLength: Int = DEFAULT_LENGTH_FIELD_LENGTH,
    val lengthIncludesHeader: Boolean = DEFAULT_LENGTH_INCLUDES_HEADER,
    val stripLengthHeader: Boolean = DEFAULT_STRIP_LENGTH_HEADER,
    val maxFrameLength: Int = maxFrameSizeForDigits(lengthFieldLength, lengthIncludesHeader, stripLengthHeader),
) : FramingStrategy {

    private val maxEncodedLength: Int = maxEncodedValueForDigits(lengthFieldLength)

    init {
        require(lengthFieldLength in 1..9) {
            "lengthFieldLength must be between 1 and 9, but was $lengthFieldLength"
        }
        val maxPossible = maxFrameSizeForDigits(lengthFieldLength, lengthIncludesHeader, stripLengthHeader)
        require(maxFrameLength in 1..maxPossible) {
            "maxFrameLength must be between 1 and $maxPossible for lengthFieldLength=$lengthFieldLength " +
                "(lengthIncludesHeader=$lengthIncludesHeader, stripLengthHeader=$stripLengthHeader), but was $maxFrameLength"
        }
    }

    override fun createDecoder(): ChannelInboundHandler =
        AsciiLengthFieldDecoder(
            lengthFieldLength = lengthFieldLength,
            lengthIncludesHeader = lengthIncludesHeader,
            stripLengthHeader = stripLengthHeader,
            maxFrameLength = maxFrameLength,
        )

    override fun createEncoder(): ChannelOutboundHandler =
        AsciiLengthFieldEncoder(
            lengthFieldLength = lengthFieldLength,
            lengthIncludesHeader = lengthIncludesHeader,
            stripLengthHeader = stripLengthHeader,
            maxFrameLength = maxFrameLength,
            maxEncodedLength = maxEncodedLength,
        )

    private class AsciiLengthFieldDecoder(
        private val lengthFieldLength: Int,
        private val lengthIncludesHeader: Boolean,
        private val stripLengthHeader: Boolean,
        private val maxFrameLength: Int,
    ) : ByteToMessageDecoder() {

        override fun decode(ctx: ChannelHandlerContext, input: ByteBuf, out: MutableList<Any>) {
            if (input.readableBytes() < lengthFieldLength) {
                return
            }

            input.markReaderIndex()
            val parsedLength = readAsciiLength(input)
            val bodyLength = if (lengthIncludesHeader) {
                parsedLength - lengthFieldLength
            } else {
                parsedLength
            }

            val outputLength = if (stripLengthHeader) bodyLength else lengthFieldLength + bodyLength
            if (bodyLength < 0 || outputLength > maxFrameLength) {
                input.skipBytes(input.readableBytes())
                throw CorruptedFrameException(
                    "Invalid frame length (bodyLength=$bodyLength, outputLength=$outputLength, rawHeader=$parsedLength, maxFrameLength=$maxFrameLength)",
                )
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

        private fun readAsciiLength(input: ByteBuf): Int {
            var value = 0
            for (i in 0 until lengthFieldLength) {
                val byte = input.readByte().toInt()
                if (byte !in '0'.code..'9'.code) {
                    input.skipBytes(input.readableBytes())
                    throw CorruptedFrameException(
                        "Non-digit byte in ASCII length header at index $i: 0x${(byte and 0xFF).toString(16)}",
                    )
                }
                value = value * 10 + (byte - '0'.code)
            }
            return value
        }
    }

    private class AsciiLengthFieldEncoder(
        private val lengthFieldLength: Int,
        private val lengthIncludesHeader: Boolean,
        private val stripLengthHeader: Boolean,
        private val maxFrameLength: Int,
        private val maxEncodedLength: Int,
    ) : MessageToByteEncoder<ByteArray>() {

        override fun encode(ctx: ChannelHandlerContext, msg: ByteArray, out: ByteBuf) {
            if (!stripLengthHeader && hasEmbeddedLengthHeader(msg, lengthFieldLength, lengthIncludesHeader)) {
                if (msg.size > maxFrameLength) {
                    throw FepFrameException(
                        "Outbound telegram length ${msg.size} exceeds maxFrameLength=$maxFrameLength",
                    )
                }
                out.ensureWritable(msg.size)
                out.writeBytes(msg)
                return
            }

            val encodedTotalSize = if (stripLengthHeader) msg.size else lengthFieldLength + msg.size
            if (encodedTotalSize > maxFrameLength) {
                throw FepFrameException(
                    "Outbound payload length $encodedTotalSize exceeds maxFrameLength=$maxFrameLength",
                )
            }

            val headerValue = if (lengthIncludesHeader) {
                msg.size + lengthFieldLength
            } else {
                msg.size
            }

            if (headerValue > maxEncodedLength) {
                throw FepFrameException(
                    "Encoded length $headerValue exceeds representable max $maxEncodedLength for $lengthFieldLength ASCII digits",
                )
            }

            val headerBytes = headerValue.toString()
                .padStart(lengthFieldLength, '0')
                .toByteArray(StandardCharsets.US_ASCII)

            out.ensureWritable(headerBytes.size + msg.size)
            out.writeBytes(headerBytes)
            out.writeBytes(msg)
        }
    }

    companion object {
        const val DEFAULT_LENGTH_FIELD_LENGTH = 8
        const val DEFAULT_LENGTH_INCLUDES_HEADER = true
        const val DEFAULT_STRIP_LENGTH_HEADER = false

        fun maxEncodedValueForDigits(digits: Int): Int {
            require(digits in 1..9) { "digits must be between 1 and 9" }
            var result = 1
            repeat(digits) { result *= 10 }
            return result - 1
        }

        fun maxPayloadSizeForDigits(digits: Int, lengthIncludesHeader: Boolean): Int {
            val maxEncoded = maxEncodedValueForDigits(digits)
            return if (lengthIncludesHeader) maxEncoded - digits else maxEncoded
        }

        fun maxFrameSizeForDigits(
            digits: Int,
            lengthIncludesHeader: Boolean,
            stripLengthHeader: Boolean,
        ): Int {
            val maxEncoded = maxEncodedValueForDigits(digits)
            return when {
                stripLengthHeader && lengthIncludesHeader -> maxEncoded - digits
                !stripLengthHeader && !lengthIncludesHeader -> (maxEncoded.toLong() + digits).coerceAtMost(Int.MAX_VALUE.toLong()).toInt()
                else -> maxEncoded
            }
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
    }
}
