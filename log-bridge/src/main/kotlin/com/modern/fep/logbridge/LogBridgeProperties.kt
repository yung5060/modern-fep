package com.modern.fep.logbridge

import org.springframework.boot.context.properties.ConfigurationProperties

/**
 * ActiveMQ Artemis 복제 로그 큐(`FEP.TX.LOG.MIRROR.Q`) → Kafka(`fep-tx-raw`)
 * 경량 브릿지 설정 (`fep.logbridge.*`).
 */
@ConfigurationProperties(prefix = "fep.logbridge")
data class LogBridgeProperties(
    val enabled: Boolean = true,
    val sourceQueue: String = DEFAULT_SOURCE_QUEUE,
    val targetTopic: String = DEFAULT_TARGET_TOPIC,
    val listenerConcurrency: String = "1-2",
) {
    init {
        require(sourceQueue.isNotBlank()) { "sourceQueue must not be blank" }
        require(targetTopic.isNotBlank()) { "targetTopic must not be blank" }
        require(listenerConcurrency.isNotBlank()) { "listenerConcurrency must not be blank" }
    }

    companion object {
        const val DEFAULT_SOURCE_QUEUE = "FEP.TX.LOG.MIRROR.Q"
        const val DEFAULT_TARGET_TOPIC = "fep-tx-raw"
    }
}
