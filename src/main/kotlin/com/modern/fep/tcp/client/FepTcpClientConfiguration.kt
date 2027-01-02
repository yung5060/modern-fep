package com.modern.fep.tcp.client

import com.modern.fep.metrics.FepMetrics
import com.modern.fep.tcp.protocol.AsciiLengthFieldFramingStrategy
import com.modern.fep.txlog.FepTxLogPublisher
import com.modern.fep.tcp.protocol.CorrelationIdExtractor
import com.modern.fep.tcp.protocol.FixedOffsetCorrelationIdExtractor
import com.modern.fep.tcp.protocol.FixedPayloadHeartbeatProtocol
import com.modern.fep.tcp.protocol.FramingStrategy
import com.modern.fep.tcp.protocol.HeartbeatProtocol
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.SmartLifecycle
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicBoolean

/**
 * `fep.tcp.client.enabled=true` 설정 시 기본 대외기관 TCP Client 빈과
 * Spring 수명주기(자동 시작 및 우아한 종료)를 등록한다.
 */
@Configuration
@EnableConfigurationProperties(FepTcpClientProperties::class)
@ConditionalOnProperty(prefix = "fep.tcp.client", name = ["enabled"], havingValue = "true")
class FepTcpClientConfiguration {

    @Bean
    @ConditionalOnMissingBean
    fun framingStrategy(properties: FepTcpClientProperties): FramingStrategy {
        val framing = properties.framing
        val maxPossible = AsciiLengthFieldFramingStrategy.maxFrameSizeForDigits(
            digits = framing.lengthFieldLength,
            lengthIncludesHeader = framing.lengthIncludesHeader,
            stripLengthHeader = framing.stripLengthHeader,
        )
        // 8자리 길이 헤더 사용 시에도 손상된 프레임의 100MB 과할당을 막기 위해 미지정 기본 상한을 10MB로 안전 클램핑한다.
        val maxFrameLength = framing.maxFrameLength ?: minOf(DEFAULT_SAFE_MAX_FRAME_BYTES, maxPossible)
        return AsciiLengthFieldFramingStrategy(
            lengthFieldLength = framing.lengthFieldLength,
            lengthIncludesHeader = framing.lengthIncludesHeader,
            maxFrameLength = maxFrameLength,
            stripLengthHeader = framing.stripLengthHeader,
        )
    }

    companion object {
        const val DEFAULT_SAFE_MAX_FRAME_BYTES: Int = 10 * 1024 * 1024 // 10 MiB
    }

    @Bean
    @ConditionalOnMissingBean
    fun correlationIdExtractor(properties: FepTcpClientProperties): CorrelationIdExtractor =
        FixedOffsetCorrelationIdExtractor(
            offset = properties.correlation.offset,
            length = properties.correlation.length,
        )

    @Bean
    @ConditionalOnMissingBean
    fun heartbeatProtocol(properties: FepTcpClientProperties): HeartbeatProtocol =
        FixedPayloadHeartbeatProtocol(
            requestPayload = properties.heartbeat.requestPayload.toByteArray(StandardCharsets.US_ASCII),
            responsePayload = properties.heartbeat.responsePayload.toByteArray(StandardCharsets.US_ASCII),
            respondToIncomingPing = properties.heartbeat.respondToIncomingPing,
        )

    @Bean
    @ConditionalOnMissingBean
    fun fepTcpClient(
        properties: FepTcpClientProperties,
        framingStrategy: FramingStrategy,
        correlationIdExtractor: CorrelationIdExtractor,
        heartbeatProtocol: HeartbeatProtocol,
        metricsProvider: ObjectProvider<FepMetrics>,
        txLogPublisherProvider: ObjectProvider<FepTxLogPublisher>,
    ): FepTcpClient = NettyPersistentTcpClient(
        config = properties.toClientConfig(),
        framingStrategy = framingStrategy,
        correlationIdExtractor = correlationIdExtractor,
        heartbeatProtocol = heartbeatProtocol,
        metrics = metricsProvider.getIfAvailable { FepMetrics.NOOP },
        txLogPublisher = txLogPublisherProvider.getIfAvailable { FepTxLogPublisher.NOOP },
    )

    @Bean
    fun fepTcpClientLifecycle(client: FepTcpClient): SmartLifecycle =
        object : SmartLifecycle {
            private val running = AtomicBoolean(false)

            override fun start() {
                if (running.compareAndSet(false, true)) {
                    client.start()
                }
            }

            override fun stop() {
                if (running.compareAndSet(true, false)) {
                    client.close()
                }
            }

            override fun isRunning(): Boolean = running.get()
        }
}
