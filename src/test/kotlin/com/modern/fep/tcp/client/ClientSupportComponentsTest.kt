package com.modern.fep.tcp.client

import com.modern.fep.tcp.exception.FepConnectionClosedException
import com.modern.fep.tcp.exception.FepDuplicateCorrelationIdException
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import kotlin.random.Random
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

class ClientSupportComponentsTest {

    @Test
    fun `ExponentialBackoffPolicy는 지수적으로 증가하며 maxDelay 상한을 지킨다`() {
        val policy = ExponentialBackoffPolicy(
            config = ReconnectConfig(
                initialDelay = 100.milliseconds,
                maxDelay = 500.milliseconds,
                multiplier = 2.0,
                jitterFactor = 0.0,
            ),
        )

        assertEquals(100.milliseconds, policy.nextDelay(1))
        assertEquals(200.milliseconds, policy.nextDelay(2))
        assertEquals(400.milliseconds, policy.nextDelay(3))
        assertEquals(500.milliseconds, policy.nextDelay(4))
        assertEquals(500.milliseconds, policy.nextDelay(10))
    }

    @Test
    fun `ExponentialBackoffPolicy는 jitterFactor 범위 내의 지연을 계산한다`() {
        val policy = ExponentialBackoffPolicy(
            config = ReconnectConfig(
                initialDelay = 1000.milliseconds,
                maxDelay = 10.seconds,
                multiplier = 2.0,
                jitterFactor = 0.2,
            ),
            random = Random(42),
        )

        repeat(20) {
            val delay = policy.nextDelay(1)
            assertTrue(delay in 800.milliseconds..1200.milliseconds, "Delay $delay out of jitter range")
        }
    }

    @Test
    fun `PendingRequestRegistry는 중복 거래고유번호를 거부하고 Fail-Fast를 지원한다`() = runTest {
        val registry = PendingRequestRegistry()

        val deferred1 = registry.register("TX001")
        assertThrows<FepDuplicateCorrelationIdException> {
            registry.register("TX001")
        }

        val deferred2 = registry.register("TX002")
        assertEquals(2, registry.size)

        val responseBytes = "RES_TX001".toByteArray()
        assertTrue(registry.complete("TX001", responseBytes))
        assertArrayEquals(responseBytes, deferred1.await())
        assertEquals(1, registry.size)

        // 이미 완료된 요청을 뒤늦게 제거 시도해도 false
        assertFalse(registry.remove("TX001", deferred1))

        val failedCount = registry.failAll(FepConnectionClosedException("dropped"))
        assertEquals(1, failedCount)
        assertEquals(0, registry.size)
        assertThrows<FepConnectionClosedException> {
            deferred2.await()
        }
    }
}
