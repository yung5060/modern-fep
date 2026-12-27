package com.modern.fep.eai.jms.inbound

import com.modern.fep.eai.jms.JmsMessageCodec
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.springframework.jms.core.JmsTemplate

/**
 * 대외기관/VAN으로부터 유입된 타발 요청 전문을 EAI 타발 요청 큐(`FEP.INBOUND.REQ.Q`)로 발행하는 추상화.
 */
interface InboundJmsRequestPublisher {
    suspend fun publishRequest(
        requestQueue: String,
        correlationId: String?,
        sourceChannelId: String,
        payload: ByteArray,
    )
}

/**
 * Spring [JmsTemplate] 기반 타발 요청 발행기.
 * 블로킹 JMS I/O를 [Dispatchers.IO]로 격리해 Netty EventLoop를 블로킹하지 않는다.
 */
class SpringInboundJmsRequestPublisher(
    private val jmsTemplate: JmsTemplate,
    private val messageCodec: JmsMessageCodec = JmsMessageCodec(),
) : InboundJmsRequestPublisher {

    override suspend fun publishRequest(
        requestQueue: String,
        correlationId: String?,
        sourceChannelId: String,
        payload: ByteArray,
    ) = withContext(Dispatchers.IO) {
        jmsTemplate.send(requestQueue) { session ->
            messageCodec.createInboundRequestMessage(
                session = session,
                correlationId = correlationId,
                sourceChannelId = sourceChannelId,
                payload = payload,
            )
        }
    }
}
