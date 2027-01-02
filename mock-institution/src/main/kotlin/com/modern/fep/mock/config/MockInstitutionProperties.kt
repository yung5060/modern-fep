package com.modern.fep.mock.config

import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

/**
 * Mock 대외기관 TCP Server 및 Mock VAN TCP Client 설정 (`mock.institution.*`).
 */
@ConfigurationProperties(prefix = "mock.institution")
data class MockInstitutionProperties(
    val server: ServerProperties = ServerProperties(),
    val vanClient: VanClientProperties = VanClientProperties(),
    val coreSimulator: CoreSimulatorProperties = CoreSimulatorProperties(),
) {
    data class ServerProperties(
        val enabled: Boolean = true,
        val host: String = "0.0.0.0",
        val port: Int = 9000,
        val lengthFieldLength: Int = 8,
        val lengthIncludesHeader: Boolean = true,
        val stripLengthHeader: Boolean = false,
        val defaultDelayMs: Long = 0L,
        val respondToHeartbeat: Boolean = true,
        val readerIdleTimeout: Duration = Duration.ofSeconds(120),
    )

    data class VanClientProperties(
        val enabled: Boolean = false,
        val host: String = "127.0.0.1",
        val port: Int = 9100,
        val lengthFieldLength: Int = 8,
        val lengthIncludesHeader: Boolean = true,
        val stripLengthHeader: Boolean = false,
        val connectTimeout: Duration = Duration.ofSeconds(5),
        val requestTimeout: Duration = Duration.ofSeconds(10),
        val reconnectDelay: Duration = Duration.ofSeconds(2),
        val heartbeatEnabled: Boolean = true,
        val writerIdleTimeout: Duration = Duration.ofSeconds(30),
        val readerIdleTimeout: Duration = Duration.ofSeconds(75),
    )

    data class CoreSimulatorProperties(
        val enabled: Boolean = false,
        val requestQueue: String = "FEP.INBOUND.REQ.Q",
        val responseQueue: String = "FEP.INBOUND.RES.Q",
        val outboundRequestQueue: String = "FEP.OUTBOUND.REQ.Q",
        val outboundResponseQueue: String = "FEP.OUTBOUND.RES.Q",
        val outboundDefaultTimeoutMs: Long = 10_000L,
        val listenerConcurrency: String = "2-4",
        val defaultDelayMs: Long = 0L,
        val messageTtl: Duration = Duration.ofSeconds(30),
    ) {
        init {
            require(!messageTtl.isNegative) { "messageTtl must be >= 0: $messageTtl" }
        }
    }
}
