package com.modern.fep.logbridge

import jakarta.annotation.PreDestroy
import jakarta.jms.ConnectionFactory
import jakarta.jms.Message
import jakarta.jms.Session
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.jms.annotation.EnableJms
import org.springframework.jms.annotation.JmsListener
import org.springframework.jms.config.DefaultJmsListenerContainerFactory
import org.springframework.kafka.core.KafkaTemplate
import tools.jackson.databind.ObjectMapper
import java.util.concurrent.atomic.AtomicLong

/**
 * ActiveMQ Artemis 복제 큐(`FEP.TX.LOG.MIRROR.Q`)를 소비해
 * Kafka 토픽(`fep-tx-raw`)으로 ZSTD 배치 발행하는 경량 브릿지.
 *
 * - 원문 바이트의 파싱·마스킹 없이 24B 공통부와 메타데이터만 `JSONEachRow` Envelope로 래핑한다.
 * - Kafka Producer의 `linger.ms=10`, `batch.size=65536`, `compression.type=zstd` 배치 압축 효율을
 *   극대화하기 위해 비동기 파이프라인(`KafkaTemplate.send`)으로 발행한다.
 */
class JmsToKafkaLogBridge(
    private val kafkaTemplate: KafkaTemplate<String, ByteArray>,
    private val objectMapper: ObjectMapper,
    private val properties: LogBridgeProperties,
    private val metrics: LogBridgeMetrics,
) : AutoCloseable {

    private val logger = LoggerFactory.getLogger(JmsToKafkaLogBridge::class.java)

    private val _forwardedCount = AtomicLong(0)
    private val _failedCount = AtomicLong(0)

    val forwardedCount: Long
        get() = _forwardedCount.get()

    val failedCount: Long
        get() = _failedCount.get()

    @JmsListener(
        destination = "\${fep.logbridge.source-queue:FEP.TX.LOG.MIRROR.Q}",
        containerFactory = LogBridgeConfiguration.LISTENER_FACTORY_BEAN_NAME,
    )
    fun onMirrorLogMessage(message: Message) {
        var direction = "UNKNOWN"
        try {
            val envelope = TxLogEnvelopeMapper.fromJmsMessage(message)
            direction = envelope.direction

            val jsonBytes = objectMapper.writeValueAsBytes(envelope)
            val partitionKey = envelope.guid.ifBlank { "NO_GUID" }

            kafkaTemplate.send(properties.targetTopic, partitionKey, jsonBytes).whenComplete { _, ex ->
                if (ex == null) {
                    _forwardedCount.incrementAndGet()
                    metrics.recordForwarded(envelope.direction, envelope.payloadSize, jsonBytes.size)
                } else {
                    _failedCount.incrementAndGet()
                    metrics.recordFailed(envelope.direction)
                    logger.warn(
                        "Failed to publish tx log envelope to Kafka topic '{}' (guid='{}', direction={}, bytes={}): {}",
                        properties.targetTopic,
                        envelope.guid,
                        envelope.direction,
                        envelope.payloadSize,
                        ex.message,
                    )
                }
            }
        } catch (ex: Throwable) {
            _failedCount.incrementAndGet()
            metrics.recordFailed(direction)
            logger.warn(
                "Failed to convert/dispatch mirror JMS message from '{}' to Kafka: {}",
                properties.sourceQueue,
                ex.message,
            )
        }
    }

    @PreDestroy
    override fun close() {
        logger.info(
            "Flushing Kafka producer before stopping JmsToKafkaLogBridge (forwarded={}, failed={})...",
            forwardedCount,
            failedCount,
        )
        runCatching { kafkaTemplate.flush() }
            .onFailure { logger.warn("Error flushing Kafka producer on shutdown: {}", it.message) }
    }
}

@Configuration
@EnableJms
@ConditionalOnProperty(
    prefix = "fep.logbridge",
    name = ["enabled"],
    havingValue = "true",
    matchIfMissing = true,
)
class LogBridgeConfiguration {

    @Bean(name = [LISTENER_FACTORY_BEAN_NAME])
    fun logBridgeJmsListenerContainerFactory(
        connectionFactory: ConnectionFactory,
        properties: LogBridgeProperties,
    ): DefaultJmsListenerContainerFactory = DefaultJmsListenerContainerFactory().apply {
        setConnectionFactory(connectionFactory)
        setConcurrency(properties.listenerConcurrency)
        setSessionAcknowledgeMode(Session.AUTO_ACKNOWLEDGE)
    }

    @Bean
    fun jmsToKafkaLogBridge(
        kafkaTemplate: KafkaTemplate<String, ByteArray>,
        objectMapper: ObjectMapper,
        properties: LogBridgeProperties,
        metrics: LogBridgeMetrics,
    ): JmsToKafkaLogBridge = JmsToKafkaLogBridge(
        kafkaTemplate = kafkaTemplate,
        objectMapper = objectMapper,
        properties = properties,
        metrics = metrics,
    )

    companion object {
        const val LISTENER_FACTORY_BEAN_NAME = "logBridgeJmsListenerContainerFactory"
    }
}
