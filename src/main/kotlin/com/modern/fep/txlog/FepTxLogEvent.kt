package com.modern.fep.txlog

/**
 * FEP 대외 송수신 거래 로그의 방향 구분.
 */
enum class FepTxLogDirection {
    /** 당발 요청: FEP → 대외기관 TCP 송신 */
    OUTBOUND_REQ,

    /** 당발 응답: 대외기관 → FEP TCP 수신 */
    OUTBOUND_RES,

    /** 타발 요청: VAN/대외기관 → FEP TCP 수신 */
    INBOUND_REQ,

    /** 타발 응답: FEP → VAN/대외기관 TCP 송신 */
    INBOUND_RES,
}

/**
 * 거래 로그 JMS 메시지에 부착하는 최소 실행 메타데이터 헤더 키 규약.
 *
 * 전문 본문(Body)은 EUC-KR 바이트 오프셋 보존을 위해 원문 `ByteArray` 그대로
 * `BytesMessage`에 적재하며, 파싱·Base64·압축은 다운스트림 브릿지(`:log-bridge`)에 위임한다.
 */
object FepTxLogHeaders {
    const val DIRECTION = "FEP_LOG_DIRECTION"
    const val GUID = "FEP_LOG_GUID"
    const val CHANNEL_ID = "FEP_LOG_CHANNEL_ID"
    const val EVENT_TIME_MS = "FEP_LOG_EVENT_TIME_MS"
    const val ELAPSED_MS = "FEP_LOG_ELAPSED_MS"
    const val PAYLOAD_SIZE = "FEP_LOG_PAYLOAD_SIZE"
}

/**
 * FEP 송수신 지점에서 캡처한 비동기 거래 로그 이벤트.
 *
 * @property direction 거래 송수신 방향
 * @property payload 전문 원문 바이트 (EUC-KR 바이트 원형 보존, 문자열 변환 금지)
 * @property guid 거래고유번호(Correlation ID). 추출 불가 시 null
 * @property channelId Netty TCP 소켓 채널 식별자
 * @property eventTimeMs 이벤트 캡처 시각 (epoch millis)
 * @property elapsedMs STATEFUL 응답 시 측정된 왕복 소요시간(ms). 요청 또는 STATELESS 시 null
 */
data class FepTxLogEvent(
    val direction: FepTxLogDirection,
    val payload: ByteArray,
    val guid: String? = null,
    val channelId: String? = null,
    val eventTimeMs: Long = System.currentTimeMillis(),
    val elapsedMs: Long? = null,
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is FepTxLogEvent) return false
        return direction == other.direction &&
            payload.contentEquals(other.payload) &&
            guid == other.guid &&
            channelId == other.channelId &&
            eventTimeMs == other.eventTimeMs &&
            elapsedMs == other.elapsedMs
    }

    override fun hashCode(): Int {
        var result = direction.hashCode()
        result = 31 * result + payload.contentHashCode()
        result = 31 * result + (guid?.hashCode() ?: 0)
        result = 31 * result + (channelId?.hashCode() ?: 0)
        result = 31 * result + eventTimeMs.hashCode()
        result = 31 * result + (elapsedMs?.hashCode() ?: 0)
        return result
    }

    override fun toString(): String =
        "FepTxLogEvent(direction=$direction, guid=$guid, channelId=$channelId, " +
            "eventTimeMs=$eventTimeMs, elapsedMs=$elapsedMs, payloadBytes=${payload.size})"
}
