package com.modern.fep.tcp.client

import com.modern.fep.tcp.protocol.AsciiLengthFieldFramingStrategy
import com.modern.fep.tcp.protocol.FixedOffsetCorrelationIdExtractor
import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration
import kotlin.time.toKotlinDuration

/**
 * Spring Boot 외부 설정(`fep.tcp.client.*`) 바인딩 프로퍼티.
 *
 * 기본적으로 `enabled = false`이므로 대외기관 주소가 설정되지 않은 로컬 실행/테스트 환경에서도
 * Spring 컨텍스트가 불필요한 외부 접속을 시도하지 않는다.
 */
@ConfigurationProperties(prefix = "fep.tcp.client")
data class FepTcpClientProperties(
    val enabled: Boolean = false,
    val name: String = "default-fep-client",
    val host: String = "127.0.0.1",
    val port: Int = 9000,
    val connectTimeout: Duration = Duration.ofSeconds(5),
    val requestTimeout: Duration = Duration.ofSeconds(10),
    val tcpNoDelay: Boolean = true,
    val keepAlive: Boolean = true,
    val ioThreads: Int = 1,
    val framing: FramingProperties = FramingProperties(),
    val correlation: CorrelationProperties = CorrelationProperties(),
    val reconnect: ReconnectProperties = ReconnectProperties(),
    val heartbeat: HeartbeatProperties = HeartbeatProperties(),
) {
    data class FramingProperties(
        val lengthFieldLength: Int = AsciiLengthFieldFramingStrategy.DEFAULT_LENGTH_FIELD_LENGTH,
        val lengthIncludesHeader: Boolean = AsciiLengthFieldFramingStrategy.DEFAULT_LENGTH_INCLUDES_HEADER,
        val stripLengthHeader: Boolean = AsciiLengthFieldFramingStrategy.DEFAULT_STRIP_LENGTH_HEADER,
        val maxFrameLength: Int? = null,
    )

    data class CorrelationProperties(
        val offset: Int = FixedOffsetCorrelationIdExtractor.DEFAULT_OFFSET,
        val length: Int = FixedOffsetCorrelationIdExtractor.DEFAULT_LENGTH,
    )

    data class ReconnectProperties(
        val enabled: Boolean = true,
        val initialDelay: Duration = Duration.ofMillis(500),
        val maxDelay: Duration = Duration.ofSeconds(30),
        val multiplier: Double = 2.0,
        val jitterFactor: Double = 0.2,
        val maxAttempts: Int? = null,
    )

    data class HeartbeatProperties(
        val enabled: Boolean = true,
        val writerIdleTimeout: Duration = Duration.ofSeconds(30),
        val readerIdleTimeout: Duration = Duration.ofSeconds(75),
        val requestPayload: String = "PING",
        val responsePayload: String = "PONG",
        val respondToIncomingPing: Boolean = true,
    )

    fun toClientConfig(): FepTcpClientConfig = FepTcpClientConfig(
        name = name,
        host = host,
        port = port,
        connectTimeout = connectTimeout.toKotlinDuration(),
        requestTimeout = requestTimeout.toKotlinDuration(),
        tcpNoDelay = tcpNoDelay,
        keepAlive = keepAlive,
        ioThreads = ioThreads,
        reconnect = ReconnectConfig(
            enabled = reconnect.enabled,
            initialDelay = reconnect.initialDelay.toKotlinDuration(),
            maxDelay = reconnect.maxDelay.toKotlinDuration(),
            multiplier = reconnect.multiplier,
            jitterFactor = reconnect.jitterFactor,
            maxAttempts = reconnect.maxAttempts,
        ),
        heartbeat = HeartbeatConfig(
            enabled = heartbeat.enabled,
            writerIdleTimeout = heartbeat.writerIdleTimeout.toKotlinDuration(),
            readerIdleTimeout = heartbeat.readerIdleTimeout.toKotlinDuration(),
        ),
    )
}
