package com.modern.fep.tcp.server

import com.modern.fep.metrics.FepMetrics
import com.modern.fep.tcp.protocol.AsciiLengthFieldFramingStrategy
import com.modern.fep.tcp.protocol.CorrelationIdExtractor
import com.modern.fep.tcp.protocol.FixedOffsetCorrelationIdExtractor
import com.modern.fep.tcp.protocol.FixedPayloadHeartbeatProtocol
import com.modern.fep.tcp.protocol.FramingStrategy
import com.modern.fep.tcp.protocol.HeartbeatProtocol
import com.modern.fep.txlog.FepTxLogPublisher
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
 * `fep.tcp.server.enabled=true` 설정 시 타발(Inbound) 대외기관 접속 수용용
 * [FepTcpServer] 빈과 Spring [SmartLifecycle]을 등록한다.
 */
@Configuration
@EnableConfigurationProperties(FepTcpServerProperties::class)
@ConditionalOnProperty(prefix = "fep.tcp.server", name = ["enabled"], havingValue = "true")
class FepTcpServerConfiguration {

    @Bean
    @ConditionalOnMissingBean
    fun fepTcpServer(
        properties: FepTcpServerProperties,
        framingStrategyProvider: ObjectProvider<FramingStrategy>,
        heartbeatProtocolProvider: ObjectProvider<HeartbeatProtocol>,
        correlationIdExtractorProvider: ObjectProvider<CorrelationIdExtractor>,
        metricsProvider: ObjectProvider<FepMetrics>,
        txLogPublisherProvider: ObjectProvider<FepTxLogPublisher>,
    ): FepTcpServer {
        val framingStrategy = framingStrategyProvider.getIfAvailable {
            val framing = properties.framing
            val maxPossible = AsciiLengthFieldFramingStrategy.maxFrameSizeForDigits(
                digits = framing.lengthFieldLength,
                lengthIncludesHeader = framing.lengthIncludesHeader,
                stripLengthHeader = framing.stripLengthHeader,
            )
            val maxFrameLength = framing.maxFrameLength ?: minOf(DEFAULT_SAFE_MAX_FRAME_BYTES, maxPossible)
            AsciiLengthFieldFramingStrategy(
                lengthFieldLength = framing.lengthFieldLength,
                lengthIncludesHeader = framing.lengthIncludesHeader,
                maxFrameLength = maxFrameLength,
                stripLengthHeader = framing.stripLengthHeader,
            )
        }

        val heartbeatProtocol = heartbeatProtocolProvider.getIfAvailable {
            FixedPayloadHeartbeatProtocol(
                requestPayload = properties.heartbeat.requestPayload.toByteArray(StandardCharsets.US_ASCII),
                responsePayload = properties.heartbeat.responsePayload.toByteArray(StandardCharsets.US_ASCII),
                respondToIncomingPing = properties.heartbeat.respondToIncomingPing,
            )
        }

        return NettyPersistentTcpServer(
            config = properties.toServerConfig(),
            framingStrategy = framingStrategy,
            heartbeatProtocol = heartbeatProtocol,
            metrics = metricsProvider.getIfAvailable { FepMetrics.NOOP },
            correlationIdExtractor = correlationIdExtractorProvider.getIfAvailable { FixedOffsetCorrelationIdExtractor() },
            txLogPublisher = txLogPublisherProvider.getIfAvailable { FepTxLogPublisher.NOOP },
        )
    }

    @Bean
    fun fepTcpServerLifecycle(server: FepTcpServer): SmartLifecycle =
        object : SmartLifecycle {
            private val running = AtomicBoolean(false)

            override fun start() {
                if (running.compareAndSet(false, true)) {
                    server.startSync()
                }
            }

            override fun stop() {
                if (running.compareAndSet(true, false)) {
                    server.close()
                }
            }

            override fun isRunning(): Boolean = running.get()
        }

    companion object {
        const val DEFAULT_SAFE_MAX_FRAME_BYTES: Int = 10 * 1024 * 1024 // 10 MiB
    }
}
