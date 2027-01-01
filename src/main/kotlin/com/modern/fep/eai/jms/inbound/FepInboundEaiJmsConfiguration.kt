package com.modern.fep.eai.jms.inbound

import com.modern.fep.eai.jms.JmsMessageCodec
import com.modern.fep.metrics.FepMetrics
import com.modern.fep.tcp.protocol.CorrelationIdExtractor
import com.modern.fep.tcp.protocol.FixedOffsetCorrelationIdExtractor
import com.modern.fep.tcp.server.FepTcpServer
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
 * `fep.eai.jms.inbound.enabled=true` 설정 시 타발(Inbound: 대외기관/VAN → FEP TCP Server → EAI JMS)
 * 브리지 및 응답 리스너 빈을 등록한다.
 */
@Configuration
@EnableJms
@EnableConfigurationProperties(FepInboundEaiJmsProperties::class)
@ConditionalOnProperty(prefix = "fep.eai.jms.inbound", name = ["enabled"], havingValue = "true")
class FepInboundEaiJmsConfiguration {

    @Bean
    @ConditionalOnMissingBean
    fun inboundJmsMessageCodec(): JmsMessageCodec = JmsMessageCodec()

    @Bean
    @ConditionalOnMissingBean
    fun inboundJmsRequestPublisher(
        connectionFactory: ConnectionFactory,
        messageCodecProvider: ObjectProvider<JmsMessageCodec>,
        properties: FepInboundEaiJmsProperties,
    ): InboundJmsRequestPublisher {
        // 온라인 타발 요청 전용 JmsTemplate으로 분리하여 로그 큐 등 타 발행기와 TTL/QoS 간섭을 차단한다.
        val requestTemplate = JmsTemplate(connectionFactory).apply {
            val ttlMs = properties.messageTtl.toMillis()
            if (ttlMs > 0L) {
                isExplicitQosEnabled = true
                timeToLive = ttlMs
            }
        }
        return SpringInboundJmsRequestPublisher(
            jmsTemplate = requestTemplate,
            messageCodec = messageCodecProvider.getIfAvailable { JmsMessageCodec() },
        )
    }

    @Bean(name = [LISTENER_CONTAINER_FACTORY_BEAN_NAME])
    fun fepInboundJmsListenerContainerFactory(
        connectionFactory: ConnectionFactory,
        properties: FepInboundEaiJmsProperties,
    ): DefaultJmsListenerContainerFactory = DefaultJmsListenerContainerFactory().apply {
        setConnectionFactory(connectionFactory)
        setConcurrency(properties.listenerConcurrency)
        setSessionAcknowledgeMode(Session.AUTO_ACKNOWLEDGE)
    }

    @Bean
    @ConditionalOnMissingBean(InboundJmsResponseHandler::class)
    @ConditionalOnProperty(
        prefix = "fep.eai.jms.inbound",
        name = ["mode"],
        havingValue = "STATELESS",
        matchIfMissing = true,
    )
    fun statelessInboundTcpToJmsBridge(
        tcpServer: FepTcpServer,
        requestPublisher: InboundJmsRequestPublisher,
        correlationIdExtractorProvider: ObjectProvider<CorrelationIdExtractor>,
        messageCodecProvider: ObjectProvider<JmsMessageCodec>,
        metricsProvider: ObjectProvider<FepMetrics>,
        properties: FepInboundEaiJmsProperties,
    ): StatelessInboundTcpToJmsBridge = StatelessInboundTcpToJmsBridge(
        tcpServer = tcpServer,
        requestPublisher = requestPublisher,
        requestQueue = properties.requestQueue,
        correlationIdExtractor = correlationIdExtractorProvider.getIfAvailable { FixedOffsetCorrelationIdExtractor() },
        messageCodec = messageCodecProvider.getIfAvailable { JmsMessageCodec() },
        receiverThreads = properties.stateless.receiverThreads,
        senderThreads = properties.stateless.senderThreads,
        receiveBufferCapacity = properties.stateless.receiveBufferCapacity,
        sendBufferCapacity = properties.stateless.sendBufferCapacity,
        propagateCorrelationIdHeader = properties.stateless.propagateCorrelationIdHeader,
        fallbackSingleActiveChannel = properties.stateless.fallbackSingleActiveChannel,
        metrics = metricsProvider.getIfAvailable { FepMetrics.NOOP },
    )

    @Bean
    @ConditionalOnMissingBean(InboundJmsResponseHandler::class)
    @ConditionalOnProperty(prefix = "fep.eai.jms.inbound", name = ["mode"], havingValue = "STATEFUL")
    fun statefulInboundTcpToJmsBridge(
        tcpServer: FepTcpServer,
        requestPublisher: InboundJmsRequestPublisher,
        correlationIdExtractorProvider: ObjectProvider<CorrelationIdExtractor>,
        messageCodecProvider: ObjectProvider<JmsMessageCodec>,
        timeoutResponseFactoryProvider: ObjectProvider<InboundTimeoutResponseFactory>,
        metricsProvider: ObjectProvider<FepMetrics>,
        properties: FepInboundEaiJmsProperties,
    ): StatefulInboundTcpToJmsBridge = StatefulInboundTcpToJmsBridge(
        tcpServer = tcpServer,
        requestPublisher = requestPublisher,
        requestQueue = properties.requestQueue,
        correlationIdExtractor = correlationIdExtractorProvider.getIfAvailable { FixedOffsetCorrelationIdExtractor() },
        messageCodec = messageCodecProvider.getIfAvailable { JmsMessageCodec() },
        maxInFlightRequests = properties.maxInFlightRequests,
        requestTimeout = properties.requestTimeout.toKotlinDuration(),
        timeoutResponseFactory = timeoutResponseFactoryProvider.getIfAvailable(),
        metrics = metricsProvider.getIfAvailable { FepMetrics.NOOP },
    )

    @Bean
    @ConditionalOnMissingBean
    fun inboundJmsResponseListener(responseHandler: InboundJmsResponseHandler): InboundJmsResponseListener =
        InboundJmsResponseListener(responseHandler)

    companion object {
        const val LISTENER_CONTAINER_FACTORY_BEAN_NAME = "fepInboundJmsListenerContainerFactory"
    }
}
