package com.modern.fep.eai.jms

import jakarta.jms.Message
import org.springframework.jms.annotation.JmsListener

/**
 * EAI 요청 큐(`fep.eai.jms.request-queue`)로부터 전문 메시지를 수신하여
 * 활성화된 브리지 핸들러([OutboundJmsToTcpBridge] 또는 [StatelessJmsTcpBridge])로 전달하는 Spring JMS 리스너 어댑터.
 */
class OutboundJmsListener(
    private val messageHandler: OutboundJmsMessageHandler,
) {
    @JmsListener(
        destination = "\${fep.eai.jms.request-queue:${FepEaiJmsProperties.DEFAULT_REQUEST_QUEUE}}",
        containerFactory = FepEaiJmsConfiguration.LISTENER_CONTAINER_FACTORY_BEAN_NAME,
    )
    fun onMessage(message: Message) {
        messageHandler.onJmsMessage(message)
    }
}
