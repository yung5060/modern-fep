package com.modern.fep.eai.jms

import jakarta.jms.Destination
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.springframework.jms.core.JmsTemplate

/**
 * FEP가 대외기관 TCP 응답(또는 오류)을 EAI JMS 응답 큐로 발행하는 추상화.
 */
interface JmsResponsePublisher {
    suspend fun publishSuccess(
        replyTo: Destination?,
        defaultResponseQueue: String,
        correlationId: String?,
        payload: ByteArray,
    )

    suspend fun publishError(
        replyTo: Destination?,
        defaultResponseQueue: String,
        correlationId: String,
        errorCode: String,
        errorMessage: String,
    )
}

/**
 * Spring [JmsTemplate] 기반 응답 발행 구현체.
 *
 * JMS 송신은 블로킹 I/O이므로 [Dispatchers.IO]로 격리해
 * Netty EventLoop 스레드 및 기본 연산 스레드를 블로킹하지 않는다.
 * `JMSReplyTo` 헤더가 존재하면 해당 목적지로 우선 라우팅하고, 없으면 고정 응답 큐로 발행한다.
 */
class SpringJmsResponsePublisher(
    private val jmsTemplate: JmsTemplate,
    private val messageCodec: JmsMessageCodec = JmsMessageCodec(),
) : JmsResponsePublisher {

    override suspend fun publishSuccess(
        replyTo: Destination?,
        defaultResponseQueue: String,
        correlationId: String?,
        payload: ByteArray,
    ) = withContext(Dispatchers.IO) {
        if (replyTo != null) {
            jmsTemplate.send(replyTo) { session ->
                messageCodec.createSuccessMessage(session, correlationId, payload)
            }
        } else {
            jmsTemplate.send(defaultResponseQueue) { session ->
                messageCodec.createSuccessMessage(session, correlationId, payload)
            }
        }
    }

    override suspend fun publishError(
        replyTo: Destination?,
        defaultResponseQueue: String,
        correlationId: String,
        errorCode: String,
        errorMessage: String,
    ) = withContext(Dispatchers.IO) {
        if (replyTo != null) {
            jmsTemplate.send(replyTo) { session ->
                messageCodec.createErrorMessage(session, correlationId, errorCode, errorMessage)
            }
        } else {
            jmsTemplate.send(defaultResponseQueue) { session ->
                messageCodec.createErrorMessage(session, correlationId, errorCode, errorMessage)
            }
        }
    }
}
