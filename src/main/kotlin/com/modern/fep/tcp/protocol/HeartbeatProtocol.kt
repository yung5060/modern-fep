package com.modern.fep.tcp.protocol

import java.nio.charset.StandardCharsets

/**
 * TCP 연결 유지형 소켓의 Idle 감지 시 송수신하는 Heartbeat(폴링/개시 확인) 프로토콜 추상화.
 *
 * 대외기관별로 폴링 전문 포맷(예: 0800/0810, PING/PONG 등)이 다르므로
 * 기관별 프로토콜에 맞춰 교체할 수 있도록 분리한다.
 */
interface HeartbeatProtocol {
    /**
     * Write Idle 발생 시 대외기관으로 전송할 Heartbeat 요청 전문을 생성한다.
     * `null`을 반환하면 클라이언트 측 Heartbeat 송신을 수행하지 않는다.
     */
    fun createHeartbeatRequest(): ByteArray?

    /**
     * 수신된 전문이 대외기관의 Heartbeat 응답인지 판별한다.
     * `true`를 반환하면 일반 업무 응답 매칭 대상에서 제외하고 연결 생존 확인으로 처리한다.
     */
    fun isHeartbeatResponse(payload: ByteArray): Boolean

    /**
     * 대외기관 측에서 먼저 Heartbeat 요청을 보내온 경우(양방향 폴링),
     * 이에 대한 응답 전문을 생성한다. 지원하지 않거나 해당 전문이 아니면 `null`을 반환한다.
     */
    fun createHeartbeatAck(incomingPayload: ByteArray): ByteArray? = null
}

/**
 * 고정 바이트 패턴 기반의 기본 Heartbeat 프로토콜 구현체.
 *
 * 기본값은 `"PING"` 송신 / `"PONG"` 응답 수신이며,
 * 대외기관이 `"PING"`을 먼저 보낼 경우 `"PONG"`으로 자동 응답할 수 있다.
 */
class FixedPayloadHeartbeatProtocol(
    private val requestPayload: ByteArray = DEFAULT_REQUEST_PAYLOAD,
    private val responsePayload: ByteArray = DEFAULT_RESPONSE_PAYLOAD,
    private val respondToIncomingPing: Boolean = true,
) : HeartbeatProtocol {

    override fun createHeartbeatRequest(): ByteArray = requestPayload.copyOf()

    override fun isHeartbeatResponse(payload: ByteArray): Boolean =
        matchesPayload(payload, responsePayload)

    override fun createHeartbeatAck(incomingPayload: ByteArray): ByteArray? =
        if (respondToIncomingPing && matchesPayload(incomingPayload, requestPayload)) {
            responsePayload.copyOf()
        } else {
            null
        }

    companion object {
        val DEFAULT_REQUEST_PAYLOAD: ByteArray = "PING".toByteArray(StandardCharsets.US_ASCII)
        val DEFAULT_RESPONSE_PAYLOAD: ByteArray = "PONG".toByteArray(StandardCharsets.US_ASCII)

        /**
         * 순수 Heartbeat 페이로드(`PING`/`PONG`)뿐만 아니라 `stripLengthHeader=false` 모드에서
         * 앞단에 ASCII 길이 헤더가 보존된 형태(`00000012PING`, `00000004PING` 등)도 동일하게 인식한다.
         */
        fun matchesPayload(incoming: ByteArray, expected: ByteArray): Boolean {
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
}

/**
 * 애플리케이션 레벨 Heartbeat 전문을 사용하지 않을 때(TCP Keep-Alive만 사용) 쓰는 No-Op 구현체.
 */
object NoOpHeartbeatProtocol : HeartbeatProtocol {
    override fun createHeartbeatRequest(): ByteArray? = null
    override fun isHeartbeatResponse(payload: ByteArray): Boolean = false
}
