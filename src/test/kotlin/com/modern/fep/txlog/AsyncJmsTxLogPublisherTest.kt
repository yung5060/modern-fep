package com.modern.fep.txlog

import com.modern.fep.metrics.FepMetrics
import com.modern.fep.tcp.client.FepTcpClientConfig
import com.modern.fep.tcp.client.HeartbeatConfig
import com.modern.fep.tcp.client.MockExternalInstitutionServer
import com.modern.fep.tcp.client.NettyPersistentTcpClient
import com.modern.fep.tcp.protocol.FixedLengthTelegramLayout
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.nio.charset.StandardCharsets
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.time.Duration.Companion.seconds

class AsyncJmsTxLogPublisherTest {

    @Test
    fun `브로커 전송이 블로킹되어도 publish 호출은 논블로킹으로 즉시 반환하고 버퍼 포화 시 폐기한다`() {
        runBlocking {
            val registry = SimpleMeterRegistry()
            val metrics = FepMetrics(registry)
            val firstStarted = CountDownLatch(1)
            val releaseBroker = CountDownLatch(1)
            val sentEvents = CopyOnWriteArrayList<FepTxLogEvent>()

            val publisher = AsyncJmsTxLogPublisher(
                queue = FepTxLogProperties.DEFAULT_LOG_QUEUE,
                transport = TxLogTransport { _, event ->
                    firstStarted.countDown()
                    releaseBroker.await(5, TimeUnit.SECONDS)
                    sentEvents.add(event)
                },
                bufferCapacity = 2,
                workerThreads = 1,
                metrics = metrics,
            )

            try {
                // 첫 이벤트를 워커가 꺼내 블로킹 상태에 진입할 때까지 대기
                assertTrue(
                    publisher.publish(
                        FepTxLogEvent(
                            direction = FepTxLogDirection.OUTBOUND_REQ,
                            payload = "TX0000000001FIRST".toByteArray(StandardCharsets.US_ASCII),
                            guid = "TX0000000001",
                        ),
                    ),
                )
                assertTrue(firstStarted.await(2, TimeUnit.SECONDS), "Worker should pick up first event")

                // 워커가 블로킹된 상태에서 20건을 연속 발행 -> 절대 블로킹되지 않고 빠르게 반환되어야 함
                val startedAt = System.nanoTime()
                var dropped = 0
                repeat(20) { idx ->
                    val accepted = publisher.publish(
                        FepTxLogEvent(
                            direction = FepTxLogDirection.OUTBOUND_REQ,
                            payload = "TX00000000${idx.toString().padStart(2, '0')}LOAD".toByteArray(StandardCharsets.US_ASCII),
                            guid = "TX00000000${idx.toString().padStart(2, '0')}",
                        ),
                    )
                    if (!accepted) dropped++
                }
                val publishElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt)

                assertTrue(publishElapsedMs < 200L, "publish() must be non-blocking, took ${publishElapsedMs}ms")
                assertTrue(dropped >= 18, "Expected most events dropped when bufferCapacity=2, dropped=$dropped")
                assertEquals(dropped.toLong(), publisher.droppedCount)

                val droppedMetric = registry.find(FepMetrics.METRIC_TXLOG_EVENTS)
                    .tag(FepMetrics.TAG_DIRECTION, FepTxLogDirection.OUTBOUND_REQ.name)
                    .tag(FepMetrics.TAG_OUTCOME, FepMetrics.OUTCOME_DROPPED)
                    .counter()
                    ?.count()
                assertEquals(dropped.toDouble(), droppedMetric)

                releaseBroker.countDown()
                waitUntil(2_000L) { publisher.publishedCount == (21 - dropped).toLong() }
                assertEquals(21 - dropped, sentEvents.size)
            } finally {
                releaseBroker.countDown()
                publisher.close()
            }
        }
    }

    @Test
    fun `브로커 예외를 격리하고 원문 EUC-KR 바이트를 방어 복사해 변조를 방지한다`() {
        runBlocking {
            val registry = SimpleMeterRegistry()
            val metrics = FepMetrics(registry)
            val attempt = AtomicInteger(0)
            val delivered = CopyOnWriteArrayList<FepTxLogEvent>()

            val publisher = AsyncJmsTxLogPublisher(
                queue = FepTxLogProperties.DEFAULT_LOG_QUEUE,
                transport = TxLogTransport { _, event ->
                    if (attempt.incrementAndGet() == 1) {
                        throw IllegalStateException("Simulated Artemis broker outage")
                    }
                    delivered.add(event)
                },
                bufferCapacity = 16,
                workerThreads = 1,
                metrics = metrics,
            )

            try {
                val originalBytes = FixedLengthTelegramLayout.encode(
                    guid = "LOG000000001",
                    interfaceId = "CARD_AUT",
                    responseCode = FixedLengthTelegramLayout.CODE_REQUEST,
                    customerName = "홍길동",
                    amount = 50_000L,
                    memo = "로그격리테스트",
                )
                val expectedCopy = originalBytes.copyOf()

                // 1건: 브로커 예외 발생 (격리되어 워커 유지)
                assertTrue(
                    publisher.publish(
                        FepTxLogEvent(
                            direction = FepTxLogDirection.OUTBOUND_REQ,
                            payload = originalBytes,
                            guid = "LOG000000001",
                        ),
                    ),
                )

                // 2건: 발행 직후 원본 배열을 0으로 덮어써도 큐에 적재된 바이트는 보존되어야 함
                val mutablePayload = originalBytes.copyOf()
                assertTrue(
                    publisher.publish(
                        FepTxLogEvent(
                            direction = FepTxLogDirection.OUTBOUND_RES,
                            payload = mutablePayload,
                            guid = "LOG000000001",
                            elapsedMs = 12L,
                        ),
                    ),
                )
                mutablePayload.fill(0)

                waitUntil(2_000L) { publisher.failedCount == 1L && publisher.publishedCount == 1L }
                assertEquals(1, delivered.size)
                assertArrayEquals(expectedCopy, delivered.first().payload)
                assertEquals(12L, delivered.first().elapsedMs)

                val errMetric = registry.find(FepMetrics.METRIC_TXLOG_EVENTS)
                    .tag(FepMetrics.TAG_DIRECTION, FepTxLogDirection.OUTBOUND_REQ.name)
                    .tag(FepMetrics.TAG_OUTCOME, FepMetrics.OUTCOME_ERROR)
                    .counter()
                    ?.count()
                assertEquals(1.0, errMetric)
            } finally {
                publisher.close()
            }
        }
    }

    @Test
    fun `로그 브로커가 완전 멈춤·장애 상태여도 온라인 TCP 왕복 거래는 지연이나 실패 없이 완료된다`() {
        runBlocking {
            val server = MockExternalInstitutionServer { ctx, msg ->
                ctx.writeAndFlush(
                    FixedLengthTelegramLayout.buildResponse(
                        requestPayload = msg,
                        responseCode = FixedLengthTelegramLayout.CODE_SUCCESS,
                    ),
                )
            }
            val blockForever = CountDownLatch(1)
            val failingSlowPublisher = AsyncJmsTxLogPublisher(
                queue = FepTxLogProperties.DEFAULT_LOG_QUEUE,
                transport = TxLogTransport { _, _ ->
                    blockForever.await(10, TimeUnit.SECONDS)
                    throw RuntimeException("Broker unreachable")
                },
                bufferCapacity = 1,
                workerThreads = 1,
            )

            server.start()
            val client = NettyPersistentTcpClient(
                config = FepTcpClientConfig(
                    name = "fault-isolation-client",
                    port = server.boundPort,
                    requestTimeout = 3.seconds,
                    heartbeat = HeartbeatConfig(enabled = false),
                ),
                txLogPublisher = failingSlowPublisher,
            )

            try {
                client.start()
                client.awaitConnected(3.seconds)

                val startedAt = System.nanoTime()
                repeat(10) { idx ->
                    val guid = "ISO0000000${idx.toString().padStart(2, '0')}"
                    val req = FixedLengthTelegramLayout.encode(
                        guid = guid,
                        interfaceId = "CARD_AUT",
                        responseCode = FixedLengthTelegramLayout.CODE_REQUEST,
                        customerName = "김신한",
                        amount = 10_000L + idx,
                        memo = "무영향검증",
                    )
                    val res = client.send(req)
                    val decoded = FixedLengthTelegramLayout.decode(res)
                    assertEquals(guid, decoded.guid)
                    assertEquals(FixedLengthTelegramLayout.CODE_SUCCESS, decoded.responseCode)
                    assertEquals("김신한", decoded.customerName)
                }
                val totalElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt)

                // 로그 브로커가 10초 블로킹 상태여도 온라인 TCP 10건 왕복은 수백 ms 이내 완료
                assertTrue(totalElapsedMs < 2_000L, "Online TCP traffic must not be slowed by log broker (took ${totalElapsedMs}ms)")
                assertTrue(failingSlowPublisher.droppedCount > 0L, "Overflowing log events should be dropped cleanly")
            } finally {
                blockForever.countDown()
                client.stop()
                failingSlowPublisher.close()
                server.close()
            }
        }
    }

    @Test
    fun `대용량 전문 유입 시 건수 여유가 남아있어도 maxBufferBytes 상한 초과분은 즉시 폐기하고 전송 후 예산을 회수한다`() {
        runBlocking {
            val registry = SimpleMeterRegistry()
            val metrics = FepMetrics(registry)
            val firstStarted = CountDownLatch(1)
            val releaseBroker = CountDownLatch(1)
            val oneMb = 1024 * 1024

            val publisher = AsyncJmsTxLogPublisher(
                queue = FepTxLogProperties.DEFAULT_LOG_QUEUE,
                transport = TxLogTransport { _, _ ->
                    firstStarted.countDown()
                    releaseBroker.await(5, TimeUnit.SECONDS)
                },
                bufferCapacity = 100, // 건수 여유는 충분(100건)
                maxBufferBytes = 2L * oneMb, // 바이트 예산은 2MB로 제한
                workerThreads = 1,
                metrics = metrics,
            )

            try {
                val largePayload = ByteArray(oneMb) { 0x41 }

                // 1건째(1MB) 적재 후 워커가 블로킹 전송 중 -> 여전히 1MB 예약 유지
                assertTrue(
                    publisher.publish(
                        FepTxLogEvent(
                            direction = FepTxLogDirection.OUTBOUND_RES,
                            payload = largePayload,
                            guid = "BIG000000001",
                        ),
                    ),
                )
                assertTrue(firstStarted.await(2, TimeUnit.SECONDS))

                // 2건째(1MB) -> 누적 2MB <= 2MB 허용
                assertTrue(
                    publisher.publish(
                        FepTxLogEvent(
                            direction = FepTxLogDirection.OUTBOUND_RES,
                            payload = largePayload,
                            guid = "BIG000000002",
                        ),
                    ),
                )
                assertEquals(2L * oneMb, publisher.bufferedBytes)

                // 3건째(1MB) -> 건수 여유(98건)가 남아있어도 바이트 상한(2MB) 초과로 즉시 Drop!
                val thirdAccepted = publisher.publish(
                    FepTxLogEvent(
                        direction = FepTxLogDirection.OUTBOUND_RES,
                        payload = largePayload,
                        guid = "BIG000000003",
                    ),
                )
                assertEquals(false, thirdAccepted, "Event exceeding maxBufferBytes must be dropped immediately")
                assertEquals(1L, publisher.droppedCount)

                // 브로커 해제 -> 2건 전송 완료 후 bufferedBytes가 정확히 0으로 회수되어야 함
                releaseBroker.countDown()
                waitUntil(2_000L) { publisher.publishedCount == 2L && publisher.bufferedBytes == 0L }
                assertEquals(0L, publisher.bufferedBytes)

                val gaugeBytes = registry.find(FepMetrics.METRIC_TXLOG_BUFFER_BYTES).gauge()?.value()
                assertEquals(0.0, gaugeBytes)
            } finally {
                releaseBroker.countDown()
                publisher.close()
            }
        }
    }

    private suspend fun waitUntil(timeoutMs: Long, predicate: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
        while (System.nanoTime() < deadline) {
            if (predicate()) return
            delay(15)
        }
        assertTrue(predicate(), "Condition not satisfied within ${timeoutMs}ms")
    }
}
