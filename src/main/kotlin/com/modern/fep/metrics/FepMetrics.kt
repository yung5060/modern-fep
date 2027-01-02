package com.modern.fep.metrics

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import java.util.concurrent.TimeUnit

/**
 * `modern-fep` 전용 Prometheus/Micrometer 메트릭 수집기.
 *
 * 대외기관 TCP 소켓 연결 상태, 당발/타발 TPS, 지연시간(Histogram P50/P95/P99),
 * 재연결·Heartbeat·좀비 절단·타임아웃·오류율을 통합 계측한다.
 */
class FepMetrics(
    val registry: MeterRegistry = SimpleMeterRegistry(),
) {

    // -------------------------------------------------------------------------
    // 당발 TCP Client 메트릭
    // -------------------------------------------------------------------------

    fun bindTcpClientGauges(
        clientName: String,
        isConnectedSupplier: () -> Boolean,
        pendingRequestsSupplier: () -> Int,
    ) {
        Gauge.builder(METRIC_TCP_CLIENT_CONNECTED) { if (isConnectedSupplier()) 1.0 else 0.0 }
            .description("Outbound TCP client connection status (1=connected, 0=disconnected)")
            .tag(TAG_CLIENT, clientName)
            .register(registry)

        Gauge.builder(METRIC_TCP_CLIENT_PENDING) { pendingRequestsSupplier().toDouble() }
            .description("Number of in-flight outbound TCP requests waiting for response")
            .tag(TAG_CLIENT, clientName)
            .register(registry)
    }

    fun recordTcpClientRequest(
        clientName: String,
        mode: String,
        outcome: String,
        durationNanos: Long? = null,
    ) {
        Counter.builder(METRIC_TCP_CLIENT_REQUESTS)
            .description("Total outbound TCP client requests by mode and outcome")
            .tag(TAG_CLIENT, clientName)
            .tag(TAG_MODE, mode)
            .tag(TAG_OUTCOME, outcome)
            .register(registry)
            .increment()

        if (durationNanos != null && durationNanos >= 0L) {
            Timer.builder(METRIC_TCP_CLIENT_DURATION)
                .description("Outbound TCP client round-trip latency")
                .tag(TAG_CLIENT, clientName)
                .tag(TAG_OUTCOME, outcome)
                .register(registry)
                .record(durationNanos, TimeUnit.NANOSECONDS)
        }
    }

    fun recordTcpClientReconnectAttempt(clientName: String) {
        Counter.builder(METRIC_TCP_CLIENT_RECONNECTS)
            .description("Total outbound TCP client reconnect attempts")
            .tag(TAG_CLIENT, clientName)
            .register(registry)
            .increment()
    }

    fun recordTcpClientHeartbeat(clientName: String, direction: String) {
        Counter.builder(METRIC_TCP_CLIENT_HEARTBEATS)
            .description("Total outbound TCP client heartbeat frames (sent/received)")
            .tag(TAG_CLIENT, clientName)
            .tag(TAG_DIRECTION, direction)
            .register(registry)
            .increment()
    }

    // -------------------------------------------------------------------------
    // 타발 TCP Server 메트릭
    // -------------------------------------------------------------------------

    fun bindTcpServerGauges(
        serverName: String,
        isRunningSupplier: () -> Boolean,
        activeConnectionsSupplier: () -> Int,
    ) {
        Gauge.builder(METRIC_TCP_SERVER_RUNNING) { if (isRunningSupplier()) 1.0 else 0.0 }
            .description("Inbound TCP server running status (1=running, 0=stopped)")
            .tag(TAG_SERVER, serverName)
            .register(registry)

        Gauge.builder(METRIC_TCP_SERVER_CONNECTIONS) { activeConnectionsSupplier().toDouble() }
            .description("Active persistent inbound TCP connections from external institutions/VANs")
            .tag(TAG_SERVER, serverName)
            .register(registry)
    }

    fun recordTcpServerFrame(serverName: String, direction: String, outcome: String = OUTCOME_SUCCESS) {
        Counter.builder(METRIC_TCP_SERVER_FRAMES)
            .description("Total inbound TCP server frames received or sent")
            .tag(TAG_SERVER, serverName)
            .tag(TAG_DIRECTION, direction)
            .tag(TAG_OUTCOME, outcome)
            .register(registry)
            .increment()
    }

    fun recordTcpServerHeartbeatAck(serverName: String) {
        Counter.builder(METRIC_TCP_SERVER_HEARTBEATS_ACK)
            .description("Total heartbeat PONG responses sent by inbound TCP server")
            .tag(TAG_SERVER, serverName)
            .register(registry)
            .increment()
    }

    fun recordTcpServerIdleEviction(serverName: String) {
        Counter.builder(METRIC_TCP_SERVER_IDLE_EVICTIONS)
            .description("Total stale inbound client sockets evicted due to reader idle timeout")
            .tag(TAG_SERVER, serverName)
            .register(registry)
            .increment()
    }

    // -------------------------------------------------------------------------
    // EAI(JMS) 당발 브리지 메트릭
    // -------------------------------------------------------------------------

    fun bindEaiOutboundInFlightGauge(mode: String, inFlightSupplier: () -> Int) {
        Gauge.builder(METRIC_EAI_OUTBOUND_IN_FLIGHT) { inFlightSupplier().toDouble() }
            .description("Current number of in-flight EAI outbound JMS-to-TCP transactions")
            .tag(TAG_MODE, mode)
            .register(registry)
    }

    fun recordEaiOutboundMessage(
        mode: String,
        direction: String,
        outcome: String,
        durationNanos: Long? = null,
    ) {
        Counter.builder(METRIC_EAI_OUTBOUND_MESSAGES)
            .description("Total EAI outbound bridge messages processed")
            .tag(TAG_MODE, mode)
            .tag(TAG_DIRECTION, direction)
            .tag(TAG_OUTCOME, outcome)
            .register(registry)
            .increment()

        if (durationNanos != null && durationNanos >= 0L) {
            Timer.builder(METRIC_EAI_OUTBOUND_DURATION)
                .description("End-to-end EAI outbound transaction latency inside FEP")
                .tag(TAG_MODE, mode)
                .tag(TAG_OUTCOME, outcome)
                .register(registry)
                .record(durationNanos, TimeUnit.NANOSECONDS)
        }
    }

    // -------------------------------------------------------------------------
    // EAI(JMS) 타발 브리지 메트릭
    // -------------------------------------------------------------------------

    fun bindEaiInboundPendingGauge(mode: String, pendingSupplier: () -> Int) {
        Gauge.builder(METRIC_EAI_INBOUND_PENDING) { pendingSupplier().toDouble() }
            .description("Current number of pending EAI inbound transactions waiting for internal core response")
            .tag(TAG_MODE, mode)
            .register(registry)
    }

    fun recordEaiInboundMessage(
        mode: String,
        direction: String,
        outcome: String,
        durationNanos: Long? = null,
    ) {
        Counter.builder(METRIC_EAI_INBOUND_MESSAGES)
            .description("Total EAI inbound bridge messages processed")
            .tag(TAG_MODE, mode)
            .tag(TAG_DIRECTION, direction)
            .tag(TAG_OUTCOME, outcome)
            .register(registry)
            .increment()

        if (durationNanos != null && durationNanos >= 0L) {
            Timer.builder(METRIC_EAI_INBOUND_DURATION)
                .description("End-to-end EAI inbound transaction latency inside FEP")
                .tag(TAG_MODE, mode)
                .tag(TAG_OUTCOME, outcome)
                .register(registry)
                .record(durationNanos, TimeUnit.NANOSECONDS)
        }
    }

    // -------------------------------------------------------------------------
    // 비동기 거래 로그(TxLog) 메트릭
    // -------------------------------------------------------------------------

    fun bindTxLogBufferGauge(bufferedSupplier: () -> Int) {
        Gauge.builder(METRIC_TXLOG_BUFFER_SIZE) { bufferedSupplier().toDouble() }
            .description("Current number of transaction log events queued in the async bounded buffer")
            .register(registry)
    }

    fun bindTxLogBufferBytesGauge(bufferedBytesSupplier: () -> Long) {
        Gauge.builder(METRIC_TXLOG_BUFFER_BYTES) { bufferedBytesSupplier().toDouble() }
            .description("Current total payload bytes reserved in the async txlog bounded buffer")
            .baseUnit("bytes")
            .register(registry)
    }

    fun recordTxLog(direction: String, outcome: String) {
        Counter.builder(METRIC_TXLOG_EVENTS)
            .description("Total async transaction log events by direction and outcome (success/dropped/error)")
            .tag(TAG_DIRECTION, direction)
            .tag(TAG_OUTCOME, outcome)
            .register(registry)
            .increment()
    }

    companion object {
        const val METRIC_TCP_CLIENT_CONNECTED = "fep.tcp.client.connected"
        const val METRIC_TCP_CLIENT_PENDING = "fep.tcp.client.pending.requests"
        const val METRIC_TCP_CLIENT_REQUESTS = "fep.tcp.client.requests"
        const val METRIC_TCP_CLIENT_DURATION = "fep.tcp.client.request.duration"
        const val METRIC_TCP_CLIENT_RECONNECTS = "fep.tcp.client.reconnects"
        const val METRIC_TCP_CLIENT_HEARTBEATS = "fep.tcp.client.heartbeats"

        const val METRIC_TCP_SERVER_RUNNING = "fep.tcp.server.running"
        const val METRIC_TCP_SERVER_CONNECTIONS = "fep.tcp.server.active.connections"
        const val METRIC_TCP_SERVER_FRAMES = "fep.tcp.server.frames"
        const val METRIC_TCP_SERVER_HEARTBEATS_ACK = "fep.tcp.server.heartbeats.ack"
        const val METRIC_TCP_SERVER_IDLE_EVICTIONS = "fep.tcp.server.idle.evictions"

        const val METRIC_EAI_OUTBOUND_IN_FLIGHT = "fep.eai.outbound.in.flight"
        const val METRIC_EAI_OUTBOUND_MESSAGES = "fep.eai.outbound.messages"
        const val METRIC_EAI_OUTBOUND_DURATION = "fep.eai.outbound.duration"

        const val METRIC_EAI_INBOUND_PENDING = "fep.eai.inbound.pending.requests"
        const val METRIC_EAI_INBOUND_MESSAGES = "fep.eai.inbound.messages"
        const val METRIC_EAI_INBOUND_DURATION = "fep.eai.inbound.duration"

        const val METRIC_TXLOG_BUFFER_SIZE = "fep.txlog.buffer.size"
        const val METRIC_TXLOG_BUFFER_BYTES = "fep.txlog.buffer.bytes"
        const val METRIC_TXLOG_EVENTS = "fep.txlog.events"

        const val TAG_CLIENT = "client"
        const val TAG_SERVER = "server"
        const val TAG_MODE = "mode"
        const val TAG_DIRECTION = "direction"
        const val TAG_OUTCOME = "outcome"

        const val MODE_STATEFUL = "stateful"
        const val MODE_STATELESS = "stateless"

        const val OUTCOME_SUCCESS = "success"
        const val OUTCOME_TIMEOUT = "timeout"
        const val OUTCOME_NOT_CONNECTED = "not_connected"
        const val OUTCOME_CONNECTION_CLOSED = "connection_closed"
        const val OUTCOME_DUPLICATE_ID = "duplicate_id"
        const val OUTCOME_FRAME_ERROR = "frame_error"
        const val OUTCOME_DROPPED = "dropped"
        const val OUTCOME_ERROR = "error"

        val NOOP = FepMetrics(SimpleMeterRegistry())
    }
}
