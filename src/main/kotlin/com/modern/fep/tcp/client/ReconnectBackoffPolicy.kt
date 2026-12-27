package com.modern.fep.tcp.client

import kotlin.math.min
import kotlin.math.pow
import kotlin.math.roundToLong
import kotlin.random.Random
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * 연결 단절 또는 접속 실패 시 자동 재연결 정책 설정.
 */
data class ReconnectConfig(
    val enabled: Boolean = true,
    val initialDelay: Duration = 500.milliseconds,
    val maxDelay: Duration = 30.seconds,
    val multiplier: Double = 2.0,
    val jitterFactor: Double = 0.2,
    val maxAttempts: Int? = null,
) {
    init {
        require(initialDelay > Duration.ZERO) { "initialDelay must be positive: $initialDelay" }
        require(maxDelay >= initialDelay) { "maxDelay ($maxDelay) must be >= initialDelay ($initialDelay)" }
        require(multiplier >= 1.0) { "multiplier must be >= 1.0: $multiplier" }
        require(jitterFactor in 0.0..1.0) { "jitterFactor must be in 0.0..1.0: $jitterFactor" }
        require(maxAttempts == null || maxAttempts > 0) { "maxAttempts must be null or > 0: $maxAttempts" }
    }
}

/**
 * Exponential Backoff + Jitter 재연결 대기 시간 계산기.
 */
class ExponentialBackoffPolicy(
    private val config: ReconnectConfig,
    private val random: Random = Random.Default,
) {
    /**
     * [attempt] (1부터 시작)에 해당하는 재연결 대기 시간을 계산한다.
     */
    fun nextDelay(attempt: Int): Duration {
        require(attempt >= 1) { "attempt must be >= 1, but was $attempt" }

        val initialMs = config.initialDelay.inWholeMilliseconds.toDouble()
        val maxMs = config.maxDelay.inWholeMilliseconds.toDouble()
        val exponent = (attempt - 1).coerceAtMost(30)
        val rawDelayMs = initialMs * config.multiplier.pow(exponent)
        val cappedMs = min(rawDelayMs, maxMs)

        val jitteredMs = if (config.jitterFactor > 0.0) {
            val delta = cappedMs * config.jitterFactor
            val offset = (random.nextDouble() * 2.0 - 1.0) * delta
            (cappedMs + offset).coerceIn(1.0, maxMs)
        } else {
            cappedMs
        }

        return jitteredMs.roundToLong().coerceAtLeast(1L).milliseconds
    }
}
