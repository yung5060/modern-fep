package com.modern.fep.eai.jms.inbound

import com.modern.fep.eai.jms.EaiBridgeMode
import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

/**
 * 타발(Inbound: 대외기관/VAN → FEP TCP Server → EAI JMS → 내부 시스템) 브리지 설정 (`fep.eai.jms.inbound.*`).
 */
@ConfigurationProperties(prefix = "fep.eai.jms.inbound")
data class FepInboundEaiJmsProperties(
    val enabled: Boolean = false,
    val mode: EaiBridgeMode = EaiBridgeMode.STATELESS,
    val requestQueue: String = DEFAULT_REQUEST_QUEUE,
    val responseQueue: String = DEFAULT_RESPONSE_QUEUE,
    val listenerConcurrency: String = "2-4",
    val maxInFlightRequests: Int = 256,
    val requestTimeout: Duration = Duration.ofSeconds(10),
    val messageTtl: Duration = DEFAULT_MESSAGE_TTL,
    val stateless: StatelessProperties = StatelessProperties(),
) {
    data class StatelessProperties(
        val receiverThreads: Int = 2,
        val senderThreads: Int = 2,
        val receiveBufferCapacity: Int = 1024,
        val sendBufferCapacity: Int = 1024,
        val propagateCorrelationIdHeader: Boolean = true,
        val fallbackSingleActiveChannel: Boolean = false,
    ) {
        init {
            require(receiverThreads > 0) { "receiverThreads must be > 0, but was $receiverThreads" }
            require(senderThreads > 0) { "senderThreads must be > 0, but was $senderThreads" }
            require(receiveBufferCapacity > 0) { "receiveBufferCapacity must be > 0, but was $receiveBufferCapacity" }
            require(sendBufferCapacity > 0) { "sendBufferCapacity must be > 0, but was $sendBufferCapacity" }
        }
    }

    init {
        require(requestQueue.isNotBlank()) { "requestQueue must not be blank" }
        require(responseQueue.isNotBlank()) { "responseQueue must not be blank" }
        require(listenerConcurrency.isNotBlank()) { "listenerConcurrency must not be blank" }
        require(maxInFlightRequests > 0) { "maxInFlightRequests must be > 0, but was $maxInFlightRequests" }
        require(!requestTimeout.isZero && !requestTimeout.isNegative) {
            "requestTimeout must be positive: $requestTimeout"
        }
        require(!messageTtl.isNegative) { "messageTtl must be >= 0: $messageTtl" }
    }

    companion object {
        const val DEFAULT_REQUEST_QUEUE = "FEP.INBOUND.REQ.Q"
        const val DEFAULT_RESPONSE_QUEUE = "FEP.INBOUND.RES.Q"
        val DEFAULT_MESSAGE_TTL: Duration = Duration.ofSeconds(30)
    }
}
