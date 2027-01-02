package com.modern.fep.tcp.server

import com.modern.fep.tcp.protocol.AsciiLengthFieldFramingStrategy
import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration
import kotlin.time.toKotlinDuration

/**
 * Spring Boot 외부 설정(`fep.tcp.server.*`) 바인딩 프로퍼티.
 *
 * 기본값 `enabled = false`이므로 타발 포트를 열지 않는 테스트/당발 전용 환경에서도 안전하다.
 */
@ConfigurationProperties(prefix = "fep.tcp.server")
data class FepTcpServerProperties(
    val enabled: Boolean = false,
    val name: String = "default-fep-server",
    val host: String = "0.0.0.0",
    val port: Int = 9100,
    val bossThreads: Int = 1,
    val workerThreads: Int = 2,
    val backlog: Int = 1024,
    val tcpNoDelay: Boolean = true,
    val keepAlive: Boolean = true,
    val readerIdleTimeout: Duration = Duration.ofSeconds(90),
    val framing: FramingProperties = FramingProperties(),
    val heartbeat: HeartbeatProperties = HeartbeatProperties(),
) {
    data class FramingProperties(
        val lengthFieldLength: Int = AsciiLengthFieldFramingStrategy.DEFAULT_LENGTH_FIELD_LENGTH,
        val lengthIncludesHeader: Boolean = AsciiLengthFieldFramingStrategy.DEFAULT_LENGTH_INCLUDES_HEADER,
        val stripLengthHeader: Boolean = AsciiLengthFieldFramingStrategy.DEFAULT_STRIP_LENGTH_HEADER,
        val maxFrameLength: Int? = null,
    )

    data class HeartbeatProperties(
        val requestPayload: String = "PING",
        val responsePayload: String = "PONG",
        val respondToIncomingPing: Boolean = true,
    )

    fun toServerConfig(): FepTcpServerConfig = FepTcpServerConfig(
        name = name,
        host = host,
        port = port,
        bossThreads = bossThreads,
        workerThreads = workerThreads,
        backlog = backlog,
        tcpNoDelay = tcpNoDelay,
        keepAlive = keepAlive,
        readerIdleTimeout = readerIdleTimeout.toKotlinDuration(),
    )
}
