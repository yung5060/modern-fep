package com.modern.fep.txlog

import com.modern.fep.metrics.FepMetrics
import jakarta.jms.ConnectionFactory
import jakarta.jms.DeliveryMode
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.jms.core.JmsTemplate

/**
 * `fep.txlog.enabled=true` 설정 시 ActiveMQ Artemis 원본 로그 큐(`FEP.TX.LOG.ORIG.Q`)로
 * 거래 원문 바이트를 비동기 발행하는 [FepTxLogPublisher] 빈을 등록한다.
 *
 * 온라인 REQ/RES 큐와 QoS(TTL 10분, NON_PERSISTENT 기본)가 섞이지 않도록
 * 전용 [JmsTemplate] 인스턴스를 생성해 주입한다.
 */
@Configuration
@EnableConfigurationProperties(FepTxLogProperties::class)
@ConditionalOnProperty(prefix = "fep.txlog", name = ["enabled"], havingValue = "true")
class FepTxLogConfiguration {

    @Bean
    @ConditionalOnMissingBean(FepTxLogPublisher::class)
    fun fepTxLogPublisher(
        connectionFactory: ConnectionFactory,
        properties: FepTxLogProperties,
        metricsProvider: ObjectProvider<FepMetrics>,
    ): AsyncJmsTxLogPublisher {
        val txLogJmsTemplate = JmsTemplate(connectionFactory).apply {
            isExplicitQosEnabled = true
            deliveryMode = if (properties.deliveryPersistent) {
                DeliveryMode.PERSISTENT
            } else {
                DeliveryMode.NON_PERSISTENT
            }
            timeToLive = properties.messageTtl.toMillis()
        }
        return AsyncJmsTxLogPublisher(
            queue = properties.queue,
            jmsTemplate = txLogJmsTemplate,
            bufferCapacity = properties.bufferCapacity,
            maxBufferBytes = properties.maxBufferBytes,
            workerThreads = properties.workerThreads,
            metrics = metricsProvider.getIfAvailable { FepMetrics.NOOP },
        )
    }
}
