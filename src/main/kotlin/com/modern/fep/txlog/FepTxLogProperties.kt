package com.modern.fep.txlog

import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

/**
 * 커스텀 FEP → ActiveMQ Artemis 비동기 거래 로그 발행 설정 (`fep.txlog.*`).
 */
@ConfigurationProperties(prefix = "fep.txlog")
data class FepTxLogProperties(
    val enabled: Boolean = false,
    val queue: String = DEFAULT_LOG_QUEUE,
    val bufferCapacity: Int = 4096,
    val maxBufferBytes: Long = DEFAULT_MAX_BUFFER_BYTES,
    val workerThreads: Int = 1,
    val messageTtl: Duration = DEFAULT_MESSAGE_TTL,
    val deliveryPersistent: Boolean = false,
) {
    init {
        require(queue.isNotBlank()) { "queue must not be blank" }
        require(bufferCapacity > 0) { "bufferCapacity must be > 0, but was $bufferCapacity" }
        require(maxBufferBytes > 0L) { "maxBufferBytes must be > 0, but was $maxBufferBytes" }
        require(workerThreads > 0) { "workerThreads must be > 0, but was $workerThreads" }
        require(!messageTtl.isNegative) { "messageTtl must be >= 0: $messageTtl" }
    }

    companion object {
        const val DEFAULT_LOG_QUEUE = "FEP.TX.LOG.ORIG.Q"
        const val DEFAULT_MAX_BUFFER_BYTES: Long = 32L * 1024 * 1024 // 32 MiB
        val DEFAULT_MESSAGE_TTL: Duration = Duration.ofMinutes(10)
    }
}
