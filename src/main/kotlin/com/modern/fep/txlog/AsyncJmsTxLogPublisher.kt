package com.modern.fep.txlog

import com.modern.fep.metrics.FepMetrics
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory
import org.springframework.jms.core.JmsTemplate
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.ThreadFactory
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/**
 * 거래 로그 이벤트의 실제 브로커 전송 전송 계층 추상화.
 * 단위·장애 격리 테스트에서 느린 브로커나 예외 발생을 결정론적으로 주입할 수 있다.
 */
fun interface TxLogTransport {
    fun send(queue: String, event: FepTxLogEvent)
}

/**
 * EUC-KR 원문 바이트를 가공·문자열 변환·Base64·압축 없이 순수 JMS [jakarta.jms.BytesMessage]로
 * 원본 로그 큐(`FEP.TX.LOG.ORIG.Q`)에 적재하는 기본 전송기.
 */
class JmsTxLogTransport(
    private val jmsTemplate: JmsTemplate,
) : TxLogTransport {

    override fun send(queue: String, event: FepTxLogEvent) {
        jmsTemplate.send(queue) { session ->
            session.createBytesMessage().apply {
                if (!event.guid.isNullOrBlank()) {
                    jmsCorrelationID = event.guid
                    setStringProperty(FepTxLogHeaders.GUID, event.guid)
                }
                setStringProperty(FepTxLogHeaders.DIRECTION, event.direction.name)
                if (!event.channelId.isNullOrBlank()) {
                    setStringProperty(FepTxLogHeaders.CHANNEL_ID, event.channelId)
                }
                setLongProperty(FepTxLogHeaders.EVENT_TIME_MS, event.eventTimeMs)
                if (event.elapsedMs != null) {
                    setLongProperty(FepTxLogHeaders.ELAPSED_MS, event.elapsedMs)
                }
                setIntProperty(FepTxLogHeaders.PAYLOAD_SIZE, event.payload.size)
                writeBytes(event.payload)
            }
        }
    }
}

/**
 * 유계 버퍼(`Channel.trySend`) + 전용 백그라운드 워커 스레드 풀 기반의 비동기 거래 로그 발행기.
 *
 * 장애 격리 보장:
 * - [publish]는 호출 스레드(Netty EventLoop 등)를 절대 블로킹하지 않으며 예외를 던지지 않는다.
 * - 브로커가 느려 버퍼가 포화되면 신규 이벤트를 즉시 폐기(Drop)하고 `droppedCount` 및 메트릭만 증가시킨다.
 * - 브로커가 다운되거나 전송 중 예외가 발생해도 워커가 예외를 격리 처리하고 `failedCount`만 증가시킨다.
 */
class AsyncJmsTxLogPublisher(
    private val queue: String,
    private val transport: TxLogTransport,
    bufferCapacity: Int = 4096,
    private val maxBufferBytes: Long = FepTxLogProperties.DEFAULT_MAX_BUFFER_BYTES,
    workerThreads: Int = 1,
    private val metrics: FepMetrics = FepMetrics.NOOP,
) : FepTxLogPublisher, AutoCloseable {

    constructor(
        queue: String,
        jmsTemplate: JmsTemplate,
        bufferCapacity: Int = 4096,
        maxBufferBytes: Long = FepTxLogProperties.DEFAULT_MAX_BUFFER_BYTES,
        workerThreads: Int = 1,
        metrics: FepMetrics = FepMetrics.NOOP,
    ) : this(
        queue = queue,
        transport = JmsTxLogTransport(jmsTemplate),
        bufferCapacity = bufferCapacity,
        maxBufferBytes = maxBufferBytes,
        workerThreads = workerThreads,
        metrics = metrics,
    )

    private val logger = LoggerFactory.getLogger(AsyncJmsTxLogPublisher::class.java)
    private val closed = AtomicBoolean(false)
    private val buffer = Channel<FepTxLogEvent>(capacity = bufferCapacity)

    private val _bufferedCount = AtomicInteger(0)
    private val _bufferedBytes = AtomicLong(0)
    private val _publishedCount = AtomicLong(0)
    private val _droppedCount = AtomicLong(0)
    private val _failedCount = AtomicLong(0)

    private val workerExecutor: ExecutorService = Executors.newFixedThreadPool(
        workerThreads,
        namedDaemonThreadFactory("fep-txlog-worker"),
    )
    private val workerDispatcher = workerExecutor.asCoroutineDispatcher()
    private val workerScope = CoroutineScope(
        SupervisorJob() + workerDispatcher + CoroutineName("fep-txlog-publisher"),
    )

    val bufferedCount: Int
        get() = _bufferedCount.get().coerceAtLeast(0)

    val bufferedBytes: Long
        get() = _bufferedBytes.get().coerceAtLeast(0L)

    val publishedCount: Long
        get() = _publishedCount.get()

    val droppedCount: Long
        get() = _droppedCount.get()

    val failedCount: Long
        get() = _failedCount.get()

    init {
        require(queue.isNotBlank()) { "queue must not be blank" }
        require(bufferCapacity > 0) { "bufferCapacity must be > 0, but was $bufferCapacity" }
        require(maxBufferBytes > 0L) { "maxBufferBytes must be > 0, but was $maxBufferBytes" }
        require(workerThreads > 0) { "workerThreads must be > 0, but was $workerThreads" }

        metrics.bindTxLogBufferGauge { bufferedCount }
        metrics.bindTxLogBufferBytesGauge { bufferedBytes }

        repeat(workerThreads) { workerIndex ->
            workerScope.launch(CoroutineName("fep-txlog-worker-$workerIndex")) {
                runWorkerLoop()
            }
        }

        logger.info(
            "Started AsyncJmsTxLogPublisher (queue={}, bufferCapacity={}, maxBufferBytes={}, workerThreads={}).",
            queue,
            bufferCapacity,
            maxBufferBytes,
            workerThreads,
        )
    }

    override fun publish(event: FepTxLogEvent): Boolean {
        if (closed.get()) {
            _droppedCount.incrementAndGet()
            metrics.recordTxLog(event.direction.name, FepMetrics.OUTCOME_DROPPED)
            return false
        }

        val payloadBytes = event.payload.size.toLong()
        if (!tryReserveBytes(payloadBytes)) {
            _droppedCount.incrementAndGet()
            metrics.recordTxLog(event.direction.name, FepMetrics.OUTCOME_DROPPED)
            logger.debug(
                "TxLog byte budget exceeded (current={}B + {}B > {}B); dropped event (direction={}, guid='{}').",
                bufferedBytes,
                payloadBytes,
                maxBufferBytes,
                event.direction,
                event.guid,
            )
            return false
        }

        // 호출 측 버퍼 재사용에 의한 데이터 변조를 막기 위해 바이트 예산 확보 후 원문 바이트를 방어 복사한다.
        val isolatedEvent = event.copy(payload = event.payload.copyOf())
        val offered = buffer.trySend(isolatedEvent).isSuccess
        if (offered) {
            _bufferedCount.incrementAndGet()
            return true
        }

        releaseBytes(payloadBytes)
        _droppedCount.incrementAndGet()
        metrics.recordTxLog(event.direction.name, FepMetrics.OUTCOME_DROPPED)
        logger.debug(
            "TxLog buffer full; dropped event (direction={}, guid='{}', bytes={}).",
            event.direction,
            event.guid,
            event.payload.size,
        )
        return false
    }

    private fun tryReserveBytes(bytes: Long): Boolean {
        if (bytes <= 0L) return true
        while (true) {
            val current = _bufferedBytes.get()
            if (current + bytes > maxBufferBytes) {
                return false
            }
            if (_bufferedBytes.compareAndSet(current, current + bytes)) {
                return true
            }
        }
    }

    private fun releaseBytes(bytes: Long) {
        if (bytes <= 0L) return
        _bufferedBytes.addAndGet(-bytes)
    }

    private suspend fun runWorkerLoop() {
        for (event in buffer) {
            _bufferedCount.decrementAndGet()
            val payloadBytes = event.payload.size.toLong()
            try {
                transport.send(queue, event)
                _publishedCount.incrementAndGet()
                metrics.recordTxLog(event.direction.name, FepMetrics.OUTCOME_SUCCESS)
            } catch (ex: CancellationException) {
                throw ex
            } catch (ex: Throwable) {
                _failedCount.incrementAndGet()
                metrics.recordTxLog(event.direction.name, FepMetrics.OUTCOME_ERROR)
                logger.warn(
                    "Failed to publish tx log to '{}' (direction={}, guid='{}', bytes={}): {}",
                    queue,
                    event.direction,
                    event.guid,
                    event.payload.size,
                    ex.message,
                )
            } finally {
                releaseBytes(payloadBytes)
            }
        }
    }

    @PreDestroy
    override fun close() {
        if (!closed.compareAndSet(false, true)) return
        logger.info(
            "Stopping AsyncJmsTxLogPublisher (published={}, dropped={}, failed={}, remaining={})...",
            publishedCount,
            droppedCount,
            failedCount,
            bufferedCount,
        )
        buffer.close()
        workerScope.cancel()
        workerExecutor.shutdownNow()
        runCatching { workerExecutor.awaitTermination(2, TimeUnit.SECONDS) }
    }

    private fun namedDaemonThreadFactory(prefix: String): ThreadFactory {
        val sequence = AtomicInteger(1)
        return ThreadFactory { runnable ->
            Thread(runnable, "$prefix-${sequence.getAndIncrement()}").apply {
                isDaemon = true
            }
        }
    }
}
