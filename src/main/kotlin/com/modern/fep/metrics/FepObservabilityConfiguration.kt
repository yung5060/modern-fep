package com.modern.fep.metrics

import com.modern.fep.tcp.client.FepTcpClient
import com.modern.fep.tcp.server.FepTcpServer
import io.micrometer.core.instrument.MeterRegistry
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.health.contributor.Health
import org.springframework.boot.health.contributor.HealthIndicator
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

/**
 * Spring Boot Actuator + Micrometer Prometheus 연동 자동 설정.
 *
 * - [FepMetrics] 빈 등록 (Prometheus [MeterRegistry]에 모든 FEP 커스텀 메트릭 기록)
 * - 당발 [FepTcpClient] / 타발 [FepTcpServer]가 활성화된 경우 `/actuator/health`에 실시간 회선 상태 노출
 */
@Configuration
class FepObservabilityConfiguration {

    @Bean
    @ConditionalOnMissingBean
    fun fepMetrics(meterRegistry: MeterRegistry): FepMetrics = FepMetrics(meterRegistry)

    @Bean
    @ConditionalOnProperty(prefix = "fep.tcp.client", name = ["enabled"], havingValue = "true")
    fun fepTcpClientHealthIndicator(tcpClient: FepTcpClient): HealthIndicator = HealthIndicator {
        val builder = if (tcpClient.isConnected) Health.up() else Health.down()
        builder
            .withDetail("name", tcpClient.name)
            .withDetail("state", tcpClient.currentState.name)
            .withDetail("pendingRequests", tcpClient.pendingRequestCount)
            .build()
    }

    @Bean
    @ConditionalOnProperty(prefix = "fep.tcp.server", name = ["enabled"], havingValue = "true")
    fun fepTcpServerHealthIndicator(tcpServer: FepTcpServer): HealthIndicator = HealthIndicator {
        val builder = if (tcpServer.isRunning) Health.up() else Health.down()
        builder
            .withDetail("name", tcpServer.name)
            .withDetail("state", tcpServer.state.value.name)
            .withDetail("boundPort", tcpServer.boundPort)
            .withDetail("activeConnections", tcpServer.activeConnectionCount)
            .build()
    }
}
