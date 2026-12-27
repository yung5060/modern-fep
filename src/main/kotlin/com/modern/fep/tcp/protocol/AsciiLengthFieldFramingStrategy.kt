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
 * 금융권 FEP에서 가장 널리 쓰이는 ASCII 숫자 길이 헤더 기반 프레이밍 전략.
 *
 * 예: `lengthFieldLength = 4`, `lengthIncludesHeader = false`인 경우
 * 16바이트 본문은 `"0016" + <16 bytes payload>` 형태로 송수신된다.
 * `lengthIncludesHeader = true`인 경우 `"0020" + <16 bytes payload>` 형태가 된다.
 *
 * TCP 패킷 분할(Half-Packet)과 패킷 병합(Sticky-Packet)을 Netty [ByteToMessageDecoder]로 안전하게 처리한다.
 *
 * @property lengthFieldLength ASCII 숫자 길이 헤더의 바이트 수 (기본 4바이트, 1..9 범위)
 * @property lengthIncludesHeader 길이 필드 값에 길이 헤더 자체의 바이트 수를 포함하는지 여부
 * @property maxFrameLength 허용할 최대 본문(payload) 바이트 크기
 */
class AsciiLengthFieldFramingStrategy(
    val lengthFieldLength: Int = DEFAULT_LENGTH_FIELD_LENGTH,
    val lengthIncludesHeader: Boolean = false,
    val maxFrameLength: Int = maxPayloadSizeForDigits(lengthFieldLength, lengthIncludesHeader),
) : FramingStrategy {

    private val maxEncodedLength: Int = maxEncodedValueForDigits(lengthFieldLength)

    init {
        require(lengthFieldLength in 1..9) {
            "lengthFieldLength must be between 1 and 9, but was $lengthFieldLength"
        }
        val maxPossiblePayload = maxPayloadSizeForDigits(lengthFieldLength, lengthIncludesHeader)
        require(maxFrameLength in 1..maxPossiblePayload) {
            "maxFrameLength must be between 1 and $maxPossiblePayload for lengthFieldLength=$lengthFieldLength " +
                "(lengthIncludesHeader=$lengthIncludesHeader), but was $maxFrameLength"
        }
    }

    override fun createDecoder(): ChannelInboundHandler =
        AsciiLengthFieldDecoder(
            lengthFieldLength = lengthFieldLength,
            lengthIncludesHeader = lengthIncludesHeader,
            maxFrameLength = maxFrameLength,
        )

    override fun createEncoder(): ChannelOutboundHandler =
        AsciiLengthFieldEncoder(
            lengthFieldLength = lengthFieldLength,
            lengthIncludesHeader = lengthIncludesHeader,
            maxFrameLength = maxFrameLength,
            maxEncodedLength = maxEncodedLength,
        )

    private class AsciiLengthFieldDecoder(
        private val lengthFieldLength: Int,
        private val lengthIncludesHeader: Boolean,
        private val maxFrameLength: Int,
    ) : ByteToMessageDecoder() {

        override fun decode(ctx: ChannelHandlerContext, input: ByteBuf, out: MutableList<Any>) {
            if (input.readableBytes() < lengthFieldLength) {
                return
            }

            input.markReaderIndex()
            val parsedLength = readAsciiLength(input)
            val payloadLength = if (lengthIncludesHeader) {
                parsedLength - lengthFieldLength
            } else {
                parsedLength
            }

            if (payloadLength < 0 || payloadLength > maxFrameLength) {
                input.skipBytes(input.readableBytes())
                throw CorruptedFrameException(
                    "Invalid payload length $payloadLength (rawHeader=$parsedLength, maxFrameLength=$maxFrameLength)",
                )
            }

            if (input.readableBytes() < payloadLength) {
                input.resetReaderIndex()
                return
            }

            val payload = ByteArray(payloadLength)
            input.readBytes(payload)
            out.add(payload)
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
        private val maxFrameLength: Int,
        private val maxEncodedLength: Int,
    ) : MessageToByteEncoder<ByteArray>() {

        override fun encode(ctx: ChannelHandlerContext, msg: ByteArray, out: ByteBuf) {
            if (msg.size > maxFrameLength) {
                throw FepFrameException(
                    "Outbound payload length ${msg.size} exceeds maxFrameLength=$maxFrameLength",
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
        const val DEFAULT_LENGTH_FIELD_LENGTH = 4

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
    }
}
