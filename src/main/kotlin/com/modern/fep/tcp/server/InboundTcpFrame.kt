package com.modern.fep.tcp.server

/**
 * 대외기관/VAN 상시 TCP 소켓으로부터 수신된 완전한 프레이밍 전문 단위.
 *
 * @property channelId 전문이 유입된 대외기관/VAN 소켓 채널 식별자 (응답 라우팅 키)
 * @property payload 프레이밍 길이 헤더를 제외한 순수 전문 바이트 배열
 */
data class InboundTcpFrame(
    val channelId: String,
    val payload: ByteArray,
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is InboundTcpFrame) return false
        return channelId == other.channelId && payload.contentEquals(other.payload)
    }

    override fun hashCode(): Int = 31 * channelId.hashCode() + payload.contentHashCode()
}
