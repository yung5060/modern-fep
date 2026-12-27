package com.modern.fep.eai.jms.inbound

import jakarta.jms.Message
import org.springframework.jms.annotation.JmsListener

/**
 * EAI 타발 응답 큐(`fep.eai.jms.inbound.response-queue`)로부터 내부 시스템의 처리 결과를 수신해
 * 활성화된 타발 브리지([StatelessInboundTcpToJmsBridge] 또는 [StatefulInboundTcpToJmsBridge])로 전달한다.
 */
class InboundJmsResponseListener(
    private val responseHandler: InboundJmsResponseHandler,
) {
    @JmsListener(
        destination = "\${fep.eai.jms.inbound.response-queue:${FepInboundEaiJmsProperties.DEFAULT_RESPONSE_QUEUE}}",
        containerFactory = FepInboundEaiJmsConfiguration.LISTENER_CONTAINER_FACTORY_BEAN_NAME,
    )
    fun onResponseMessage(message: Message) {
        responseHandler.onJmsResponse(message)
    }
}
