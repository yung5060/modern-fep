package com.modern.fep.logbridge

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.DistributionSummary
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.springframework.stereotype.Component

/**
 * `:log-bridge` 전용 Prometheus/Micrometer 메트릭 수집기.
 */
@Component
class LogBridgeMetrics(
    private val registry: MeterRegistry = SimpleMeterRegistry(),
) {

    fun recordForwarded(direction: String, rawPayloadBytes: Int, jsonEnvelopeBytes: Int) {
        Counter.builder(METRIC_MESSAGES)
            .description("Total log bridge messages forwarded or failed from ActiveMQ mirror queue to Kafka")
            .tag(TAG_DIRECTION, direction)
            .tag(TAG_OUTCOME, OUTCOME_FORWARDED)
            .register(registry)
            .increment()

        DistributionSummary.builder(METRIC_RAW_BYTES)
            .description("Raw EUC-KR telegram payload size in bytes")
            .baseUnit("bytes")
            .register(registry)
            .record(rawPayloadBytes.toDouble())

        DistributionSummary.builder(METRIC_ENVELOPE_BYTES)
            .description("Serialized JSONEachRow envelope size in bytes before Kafka ZSTD compression")
            .baseUnit("bytes")
            .register(registry)
            .record(jsonEnvelopeBytes.toDouble())
    }

    fun recordFailed(direction: String) {
        Counter.builder(METRIC_MESSAGES)
            .description("Total log bridge messages forwarded or failed from ActiveMQ mirror queue to Kafka")
            .tag(TAG_DIRECTION, direction)
            .tag(TAG_OUTCOME, OUTCOME_FAILED)
            .register(registry)
            .increment()
    }

    companion object {
        const val METRIC_MESSAGES = "fep.logbridge.messages"
        const val METRIC_RAW_BYTES = "fep.logbridge.payload.raw.bytes"
        const val METRIC_ENVELOPE_BYTES = "fep.logbridge.payload.envelope.bytes"

        const val TAG_DIRECTION = "direction"
        const val TAG_OUTCOME = "outcome"

        const val OUTCOME_FORWARDED = "forwarded"
        const val OUTCOME_FAILED = "failed"
    }
}
