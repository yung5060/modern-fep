package com.modern.fep.eai.jms.inbound

import jakarta.jms.Message

/**
 * 내부 시스템(승인계/계정계)이 EAI 타발 응답 큐(`FEP.INBOUND.RES.Q`)로 회신한
 * 응답 메시지를 처리하는 공통 핸들러 인터페이스.
 */
fun interface InboundJmsResponseHandler {
    fun onJmsResponse(message: Message)
}

/**
 * 타발 `STATEFUL` 모드에서 내부 시스템 응답이 제한 시간 내에 도착하지 않았을 때
 * 대외기관/VAN으로 자동 회신할 타임아웃/거절 전문을 생성하는 전략 인터페이스.
 * `null`을 반환하면 별도 타임아웃 전문을 송신하지 않는다.
 */
fun interface InboundTimeoutResponseFactory {
    fun createTimeoutResponse(requestPayload: ByteArray, correlationId: String): ByteArray?
}
