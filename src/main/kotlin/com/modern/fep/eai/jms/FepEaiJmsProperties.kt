package com.modern.fep.eai.jms

import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

/**
 * EAI(JMS) ↔ FEP(TCP) 브리지 동작 모드.
 */
enum class EaiBridgeMode {
    /** FEP가 거래고유번호(Correlation ID)를 메모리에 바인딩해 응답·타임아웃·Fail-Fast를 직접 제어 */
    STATEFUL,

    /** GUID 인메모리 바인딩 없이 송신/수신 전용 스레드 풀을 완전 분리해 패스스루 처리 (레거시 eLink 패턴 1) */
    STATELESS,
}

/**
 * EAI(JMS / ActiveMQ Artemis · TIBCO EMS 호환) 연동 설정 프로퍼티 (`fep.eai.jms.*`).
 */
@ConfigurationProperties(prefix = "fep.eai.jms")
data class FepEaiJmsProperties(
    val enabled: Boolean = false,
    val mode: EaiBridgeMode = EaiBridgeMode.STATEFUL,
    val requestQueue: String = DEFAULT_REQUEST_QUEUE,
    val responseQueue: String = DEFAULT_RESPONSE_QUEUE,
    val listenerConcurrency: String = "2-4",
    val maxInFlightRequests: Int = 256,
    val requestTimeout: Duration? = null,
    val messageTtl: Duration = DEFAULT_MESSAGE_TTL,
    val stateless: StatelessProperties = StatelessProperties(),
) {
    data class StatelessProperties(
        val senderThreads: Int = 2,
        val receiverThreads: Int = 2,
        val sendBufferCapacity: Int = 1024,
        val receiveBufferCapacity: Int = 1024,
        val propagateCorrelationIdHeader: Boolean = true,
    ) {
        init {
            require(senderThreads > 0) { "senderThreads must be > 0, but was $senderThreads" }
            require(receiverThreads > 0) { "receiverThreads must be > 0, but was $receiverThreads" }
            require(sendBufferCapacity > 0) { "sendBufferCapacity must be > 0, but was $sendBufferCapacity" }
            require(receiveBufferCapacity > 0) { "receiveBufferCapacity must be > 0, but was $receiveBufferCapacity" }
        }
    }

    init {
        require(requestQueue.isNotBlank()) { "requestQueue must not be blank" }
        require(responseQueue.isNotBlank()) { "responseQueue must not be blank" }
        require(listenerConcurrency.isNotBlank()) { "listenerConcurrency must not be blank" }
        require(maxInFlightRequests > 0) { "maxInFlightRequests must be > 0, but was $maxInFlightRequests" }
        require(requestTimeout == null || (!requestTimeout.isZero && !requestTimeout.isNegative)) {
            "requestTimeout must be positive when specified: $requestTimeout"
        }
        require(!messageTtl.isNegative) { "messageTtl must be >= 0: $messageTtl" }
    }

    companion object {
        const val DEFAULT_REQUEST_QUEUE = "FEP.OUTBOUND.REQ.Q"
        const val DEFAULT_RESPONSE_QUEUE = "FEP.OUTBOUND.RES.Q"
        val DEFAULT_MESSAGE_TTL: Duration = Duration.ofSeconds(30)
    }
}
