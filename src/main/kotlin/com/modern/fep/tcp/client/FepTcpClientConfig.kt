package com.modern.fep.tcp.client

import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * Netty [io.netty.handler.timeout.IdleStateHandler] 기반 연결 유지·Heartbeat 설정.
 *
 * - [writerIdleTimeout]: 송신 유휴 시간이 경과하면 Heartbeat(폴링) 전문을 전송한다.
 * - [readerIdleTimeout]: 수신 유휴 시간이 경과하면 좀비(Half-Open) 연결로 판단해 소켓을 종료하고 재연결을 유도한다.
 */
data class HeartbeatConfig(
    val enabled: Boolean = true,
    val writerIdleTimeout: Duration = 30.seconds,
    val readerIdleTimeout: Duration = 75.seconds,
) {
    init {
        require(!writerIdleTimeout.isNegative()) { "writerIdleTimeout must not be negative: $writerIdleTimeout" }
        require(!readerIdleTimeout.isNegative()) { "readerIdleTimeout must not be negative: $readerIdleTimeout" }
    }
}

/**
 * 대외기관 접속용 연결 유지형 TCP Client 설정 모델.
 */
data class FepTcpClientConfig(
    val name: String = "default-fep-client",
    val host: String = "127.0.0.1",
    val port: Int,
    val connectTimeout: Duration = 5.seconds,
    val requestTimeout: Duration = 10.seconds,
    val tcpNoDelay: Boolean = true,
    val keepAlive: Boolean = true,
    val ioThreads: Int = 1,
    val reconnect: ReconnectConfig = ReconnectConfig(),
    val heartbeat: HeartbeatConfig = HeartbeatConfig(),
) {
    init {
        require(name.isNotBlank()) { "name must not be blank" }
        require(host.isNotBlank()) { "host must not be blank" }
        require(port in 1..65535) { "port must be in 1..65535: $port" }
        require(connectTimeout > Duration.ZERO) { "connectTimeout must be positive: $connectTimeout" }
        require(requestTimeout > Duration.ZERO) { "requestTimeout must be positive: $requestTimeout" }
        require(ioThreads >= 1) { "ioThreads must be >= 1: $ioThreads" }
    }
}
