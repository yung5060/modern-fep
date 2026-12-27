package com.modern.fep.eai.jms

import com.modern.fep.tcp.exception.FepFrameException
import jakarta.jms.BytesMessage
import jakarta.jms.Message
import jakarta.jms.Session
import jakarta.jms.TextMessage
import java.nio.charset.StandardCharsets

/**
 * EAI(JMS) 메시지와 FEP 원시 전문 페이로드([ByteArray]) 간의 변환 및 표준 헤더 프로퍼티 규약.
 *
 * 금융권 EAI(TIBCO EMS 등) 표준인 `BytesMessage`를 기본으로 사용하며,
 * 테스트 및 텍스트 전문 편의를 위해 `TextMessage` 입력도 함께 수용한다.
 */
class JmsMessageCodec {

    /**
     * JMS 리스너 스레드에서 [Message] 본문을 [ByteArray]로 안전하게 추출한다.
     * (JMS 스펙상 Message 객체는 세션 스레드를 벗어나면 안전하지 않으므로 코루틴 위임 전에 호출해야 한다.)
     */
    fun extractPayload(message: Message): ByteArray = when (message) {
        is BytesMessage -> {
            val lengthLong = message.bodyLength
            if (lengthLong > Int.MAX_VALUE) {
                throw FepFrameException("JMS BytesMessage length $lengthLong exceeds Int.MAX_VALUE")
            }
            val length = lengthLong.toInt()
            if (length == 0) {
                ByteArray(0)
            } else {
                ByteArray(length).also { buffer ->
                    message.readBytes(buffer)
                }
            }
        }

        is TextMessage -> {
            val text = message.text ?: ""
            text.toByteArray(StandardCharsets.UTF_8)
        }

        else -> throw FepFrameException("Unsupported JMS message type: ${message::class.java.name}")
    }

    /**
     * 타발(Inbound) 대외기관/VAN 요청 전문을 EAI 요청 큐로 발행하기 위한 `BytesMessage`를 생성한다.
     * 응답 시 원래 유입된 대외기관 소켓으로 라우팅할 수 있도록 [HEADER_FEP_SOURCE_CHANNEL_ID]를 함께 싣는다.
     */
    fun createInboundRequestMessage(
        session: Session,
        correlationId: String?,
        sourceChannelId: String,
        payload: ByteArray,
    ): BytesMessage = session.createBytesMessage().apply {
        if (!correlationId.isNullOrBlank()) {
            jmsCorrelationID = correlationId
        }
        setStringProperty(HEADER_FEP_SOURCE_CHANNEL_ID, sourceChannelId)
        writeBytes(payload)
    }

    /**
     * 대외기관 정상 응답 전문을 EAI 응답용 `BytesMessage`로 생성한다.
     * Stateless 패스스루 모드에서는 [correlationId]가 `null`일 수 있다.
     */
    fun createSuccessMessage(
        session: Session,
        correlationId: String?,
        payload: ByteArray,
    ): BytesMessage = session.createBytesMessage().apply {
        if (!correlationId.isNullOrBlank()) {
            jmsCorrelationID = correlationId
        }
        setStringProperty(HEADER_FEP_STATUS, STATUS_OK)
        writeBytes(payload)
    }

    /**
     * 타임아웃·연결 단절 등 FEP 내부 오류를 EAI가 즉시 감지(Fail-Fast)할 수 있도록
     * 오류 응답 `BytesMessage`를 생성한다.
     */
    fun createErrorMessage(
        session: Session,
        correlationId: String,
        errorCode: String,
        errorMessage: String,
    ): BytesMessage = session.createBytesMessage().apply {
        jmsCorrelationID = correlationId
        setStringProperty(HEADER_FEP_STATUS, STATUS_ERROR)
        setStringProperty(HEADER_FEP_ERROR_CODE, errorCode)
        setStringProperty(HEADER_FEP_ERROR_MESSAGE, errorMessage)
    }

    companion object {
        const val HEADER_FEP_STATUS = "FEP_STATUS"
        const val HEADER_FEP_ERROR_CODE = "FEP_ERROR_CODE"
        const val HEADER_FEP_ERROR_MESSAGE = "FEP_ERROR_MESSAGE"
        const val HEADER_FEP_SOURCE_CHANNEL_ID = "FEP_SOURCE_CHANNEL_ID"

        const val STATUS_OK = "OK"
        const val STATUS_ERROR = "ERROR"

        const val ERROR_TIMEOUT = "TIMEOUT"
        const val ERROR_NOT_CONNECTED = "NOT_CONNECTED"
        const val ERROR_CONNECTION_CLOSED = "CONNECTION_CLOSED"
        const val ERROR_DUPLICATE_CORRELATION_ID = "DUPLICATE_CORRELATION_ID"
        const val ERROR_FRAME = "FRAME_ERROR"
        const val ERROR_INTERNAL = "INTERNAL_ERROR"
    }
}
