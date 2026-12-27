package com.modern.fep.tcp.server

import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * 타발(Inbound) 대외기관/VAN 상시 접속 수용용 TCP Server 설정 모델.
 *
 * @property port 0으로 지정하면 OS가 임시 포트(ephemeral port)를 할당한다(테스트 용이).
 * @property readerIdleTimeout 지정 시간 동안 Heartbeat 포함 아무 트래픽이 없는 좀비 클라이언트 소켓을 자동 정리한다.
 *                             `Duration.ZERO`이면 Idle 감지를 비활성화한다.
 */
data class FepTcpServerConfig(
    val name: String = "default-fep-server",
    val host: String = "0.0.0.0",
    val port: Int = 9100,
    val bossThreads: Int = 1,
    val workerThreads: Int = 2,
    val backlog: Int = 1024,
    val tcpNoDelay: Boolean = true,
    val keepAlive: Boolean = true,
    val readerIdleTimeout: Duration = 90.seconds,
) {
    init {
        require(name.isNotBlank()) { "name must not be blank" }
        require(host.isNotBlank()) { "host must not be blank" }
        require(port in 0..65535) { "port must be in 0..65535: $port" }
        require(bossThreads >= 1) { "bossThreads must be >= 1: $bossThreads" }
        require(workerThreads >= 1) { "workerThreads must be >= 1: $workerThreads" }
        require(backlog >= 1) { "backlog must be >= 1: $backlog" }
        require(!readerIdleTimeout.isNegative()) { "readerIdleTimeout must not be negative: $readerIdleTimeout" }
    }
}
