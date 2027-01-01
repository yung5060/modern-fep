package com.modern.fep.eai.jms

import com.modern.fep.metrics.FepMetrics
import com.modern.fep.tcp.client.FepTcpClient
import com.modern.fep.tcp.protocol.CorrelationIdExtractor
import com.modern.fep.tcp.protocol.FixedOffsetCorrelationIdExtractor
import jakarta.jms.ConnectionFactory
import jakarta.jms.Session
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.jms.annotation.EnableJms
import org.springframework.jms.config.DefaultJmsListenerContainerFactory
import org.springframework.jms.core.JmsTemplate
import kotlin.time.toKotlinDuration

/**
 * `fep.eai.jms.enabled=true` 설정 시 EAI(JMS) ↔ FEP(TCP Client) 당발 브리지 빈을 등록한다.
 *
 * 표준 `jakarta.jms.ConnectionFactory`에만 의존하므로 로컬/테스트에서는 Embedded ActiveMQ Artemis를 사용하고,
 * 운영 환경에서는 TIBCO EMS `ConnectionFactory`로 교체해도 브리지 코드는 그대로 동작한다.
 */
@Configuration
@EnableJms
@EnableConfigurationProperties(FepEaiJmsProperties::class)
@ConditionalOnProperty(prefix = "fep.eai.jms", name = ["enabled"], havingValue = "true")
class FepEaiJmsConfiguration {

    @Bean
    @ConditionalOnMissingBean
    fun jmsMessageCodec(): JmsMessageCodec = JmsMessageCodec()

    @Bean
    @ConditionalOnMissingBean
    fun jmsResponsePublisher(
        connectionFactory: ConnectionFactory,
        messageCodec: JmsMessageCodec,
        properties: FepEaiJmsProperties,
    ): JmsResponsePublisher {
        // 온라인 응답 전용 JmsTemplate으로 분리하여 추후 로그 큐 발행기와 TTL/QoS 설정이 섞이지 않게 한다.
        val replyTemplate = JmsTemplate(connectionFactory).apply {
            val ttlMs = properties.messageTtl.toMillis()
            if (ttlMs > 0L) {
                isExplicitQosEnabled = true
                timeToLive = ttlMs
            }
        }
        return SpringJmsResponsePublisher(
            jmsTemplate = replyTemplate,
            messageCodec = messageCodec,
        )
    }

    @Bean(name = [LISTENER_CONTAINER_FACTORY_BEAN_NAME])
    fun fepJmsListenerContainerFactory(
        connectionFactory: ConnectionFactory,
        properties: FepEaiJmsProperties,
    ): DefaultJmsListenerContainerFactory = DefaultJmsListenerContainerFactory().apply {
        setConnectionFactory(connectionFactory)
        setConcurrency(properties.listenerConcurrency)
        setSessionAcknowledgeMode(Session.AUTO_ACKNOWLEDGE)
    }

    @Bean
    @ConditionalOnMissingBean(OutboundJmsMessageHandler::class)
    @ConditionalOnProperty(prefix = "fep.eai.jms", name = ["mode"], havingValue = "STATEFUL", matchIfMissing = true)
    fun outboundJmsToTcpBridge(
        tcpClient: FepTcpClient,
        responsePublisher: JmsResponsePublisher,
        correlationIdExtractorProvider: ObjectProvider<CorrelationIdExtractor>,
        messageCodec: JmsMessageCodec,
        metricsProvider: ObjectProvider<FepMetrics>,
        properties: FepEaiJmsProperties,
    ): OutboundJmsToTcpBridge = OutboundJmsToTcpBridge(
        tcpClient = tcpClient,
        responsePublisher = responsePublisher,
        defaultResponseQueue = properties.responseQueue,
        correlationIdExtractor = correlationIdExtractorProvider.getIfAvailable { FixedOffsetCorrelationIdExtractor() },
        messageCodec = messageCodec,
        maxInFlightRequests = properties.maxInFlightRequests,
        requestTimeout = properties.requestTimeout?.toKotlinDuration(),
        metrics = metricsProvider.getIfAvailable { FepMetrics.NOOP },
    )

    @Bean
    @ConditionalOnMissingBean(OutboundJmsMessageHandler::class)
    @ConditionalOnProperty(prefix = "fep.eai.jms", name = ["mode"], havingValue = "STATELESS")
    fun statelessJmsTcpBridge(
        tcpClient: FepTcpClient,
        responsePublisher: JmsResponsePublisher,
        correlationIdExtractorProvider: ObjectProvider<CorrelationIdExtractor>,
        messageCodec: JmsMessageCodec,
        metricsProvider: ObjectProvider<FepMetrics>,
        properties: FepEaiJmsProperties,
    ): StatelessJmsTcpBridge = StatelessJmsTcpBridge(
        tcpClient = tcpClient,
        responsePublisher = responsePublisher,
        defaultResponseQueue = properties.responseQueue,
        correlationIdExtractor = correlationIdExtractorProvider.getIfAvailable { FixedOffsetCorrelationIdExtractor() },
        messageCodec = messageCodec,
        senderThreads = properties.stateless.senderThreads,
        receiverThreads = properties.stateless.receiverThreads,
        sendBufferCapacity = properties.stateless.sendBufferCapacity,
        receiveBufferCapacity = properties.stateless.receiveBufferCapacity,
        propagateCorrelationIdHeader = properties.stateless.propagateCorrelationIdHeader,
        metrics = metricsProvider.getIfAvailable { FepMetrics.NOOP },
    )

    @Bean
    @ConditionalOnMissingBean
    fun outboundJmsListener(messageHandler: OutboundJmsMessageHandler): OutboundJmsListener =
        OutboundJmsListener(messageHandler)

    companion object {
        const val LISTENER_CONTAINER_FACTORY_BEAN_NAME = "fepJmsListenerContainerFactory"
    }
}
