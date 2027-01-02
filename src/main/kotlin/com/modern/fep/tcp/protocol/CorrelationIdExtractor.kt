package com.modern.fep.tcp.protocol

import com.modern.fep.tcp.exception.FepFrameException
import java.nio.charset.Charset
import java.nio.charset.StandardCharsets

/**
 * 상시 연결 멀티플렉싱 환경에서 요청 전문과 응답 전문을 매칭하기 위한
 * 거래고유번호(Correlation ID) 추출 전략.
 */
fun interface CorrelationIdExtractor {
    /**
     * 전문 페이로드에서 거래고유번호를 추출한다.
     *
     * @throws FepFrameException 페이로드 길이가 부족하거나 추출에 실패한 경우
     */
    fun extract(payload: ByteArray): String
}

/**
 * 금융권 고정 길이 표준전문 헤더에서 지정된 오프셋과 길이로 거래고유번호(GUID)를 추출하는 기본 구현체.
 *
 * 기본값은 실무 표준전문 규격(`[0..8)` 8바이트 전문길이 + `[8..40)` 32바이트 날짜 기반 GUID)에 맞춰
 * `offset = 8`, `length = 32`를 사용한다.
 */
class FixedOffsetCorrelationIdExtractor(
    val offset: Int = DEFAULT_OFFSET,
    val length: Int = DEFAULT_LENGTH,
    val charset: Charset = StandardCharsets.US_ASCII,
) : CorrelationIdExtractor {

    init {
        require(offset >= 0) { "offset must be >= 0, but was $offset" }
        require(length > 0) { "length must be > 0, but was $length" }
    }

    override fun extract(payload: ByteArray): String {
        val endIndex = offset + length
        if (payload.size < endIndex) {
            throw FepFrameException(
                "Payload length ${payload.size} is shorter than required correlation ID range [$offset..<$endIndex]",
            )
        }
        val raw = String(payload, offset, length, charset).trim()
        if (raw.isEmpty()) {
            throw FepFrameException(
                "Extracted correlation ID is blank at range [$offset..<$endIndex]",
            )
        }
        return raw
    }

    companion object {
        const val DEFAULT_OFFSET = 8
        const val DEFAULT_LENGTH = 32
    }
}
