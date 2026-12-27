package com.modern.fep.eai.jms

import jakarta.jms.Message

/**
 * EAI 요청 큐로부터 수신된 JMS 메시지를 처리하는 공통 핸들러 인터페이스.
 *
 * - [OutboundJmsToTcpBridge]: GUID(Correlation ID) 기반 Stateful 멀티플렉싱 모드
 * - [StatelessJmsTcpBridge]: GUID 인메모리 바인딩 없는 송·수신 완전 분리 Stateless 모드
 */
fun interface OutboundJmsMessageHandler {
    fun onJmsMessage(message: Message)
}
