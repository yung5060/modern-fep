package com.modern.fep.eai.jms

import com.modern.fep.tcp.client.ConnectionState
import com.modern.fep.tcp.client.FepTcpClient
import jakarta.jms.Destination
import jakarta.jms.TextMessage
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.nio.charset.StandardCharsets
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

class StatelessJmsTcpBridgeTest {

    @Test
    fun `송신과 수신이 서로 다른 전용 스레드 풀에서 GUID 바인딩 없이 독립 실행된다`() = runBlocking {
        val fakeTcpClient = FakeStatelessTcpClient()
        val published = CopyOnWriteArrayList<PublishedSuccess>()
        val sendDone = CompletableDeferred<String>()
        val receiveDone = CompletableDeferred<String>()

        val publisher = object : JmsResponsePublisher {
            override suspend fun publishSuccess(
                replyTo: Destination?,
                defaultResponseQueue: String,
                correlationId: String?,
                payload: ByteArray,
            ) {
                published.add(PublishedSuccess(defaultResponseQueue, correlationId, payload))
            }

            override suspend fun publishError(
                replyTo: Destination?,
                defaultResponseQueue: String,
                correlationId: String,
                errorCode: String,
                errorMessage: String,
            ) {
                error("Stateless mode must not publish synthetic timeout/error replies on normal flow")
            }
        }

        val bridge = StatelessJmsTcpBridge(
            tcpClient = fakeTcpClient,
            responsePublisher = publisher,
            defaultResponseQueue = "FEP.STATELESS.RES.Q",
            senderThreads = 2,
            receiverThreads = 2,
            onSendCompleted = { _, threadName -> sendDone.complete(threadName) },
            onReceiveDispatched = { _, threadName -> receiveDone.complete(threadName) },
        )

        try {
            val guid = "20270102160000001OBST00000009001"
            val requestBytes = "00000047${guid}PAYLOAD"
            bridge.onJmsMessage(fakeTextMessage(requestBytes))

            val senderThread = withTimeout(3.seconds) { sendDone.await() }
            assertTrue(senderThread.startsWith("fep-stateless-sender-"), "Unexpected sender thread: $senderThread")
            assertEquals(0, fakeTcpClient.pendingRequestCount, "Stateless mode must not bind GUIDs in memory")
            assertEquals(1, fakeTcpClient.sentPayloads.size)
            assertEquals(requestBytes, String(fakeTcpClient.sentPayloads.first(), StandardCharsets.US_ASCII))

            // 대외기관 측에서 비동기로 응답(또는 비요청 전문) 도착 시뮬레이션
            val inboundText = "00000042${guid}OK"
            val inboundBytes = inboundText.toByteArray(StandardCharsets.US_ASCII)
            fakeTcpClient.emitInbound(inboundBytes)

            val receiverThread = withTimeout(3.seconds) { receiveDone.await() }
            assertTrue(receiverThread.startsWith("fep-stateless-receiver-"), "Unexpected receiver thread: $receiverThread")
            assertNotEquals(senderThread, receiverThread)

            assertEquals(1, published.size)
            assertEquals("FEP.STATELESS.RES.Q", published.first().queue)
            assertEquals(guid, published.first().correlationId)
            assertEquals(inboundText, String(published.first().payload, StandardCharsets.US_ASCII))
            assertEquals(1L, bridge.sentCount)
            assertEquals(1L, bridge.receivedCount)
        } finally {
            bridge.close()
        }
    }

    @Test
    fun `상관키를 추출할 수 없는 짧은 원시 응답 전문도 유실 없이 응답 큐로 전달된다`() = runBlocking {
        val fakeTcpClient = FakeStatelessTcpClient()
        val published = CopyOnWriteArrayList<PublishedSuccess>()
        val receiveDone = CompletableDeferred<Unit>()

        val publisher = object : JmsResponsePublisher {
            override suspend fun publishSuccess(
                replyTo: Destination?,
                defaultResponseQueue: String,
                correlationId: String?,
                payload: ByteArray,
            ) {
                published.add(PublishedSuccess(defaultResponseQueue, correlationId, payload))
            }

            override suspend fun publishError(
                replyTo: Destination?,
                defaultResponseQueue: String,
                correlationId: String,
                errorCode: String,
                errorMessage: String,
            ) = Unit
        }

        val bridge = StatelessJmsTcpBridge(
            tcpClient = fakeTcpClient,
            responsePublisher = publisher,
            defaultResponseQueue = "FEP.STATELESS.RES.Q",
            onReceiveDispatched = { _, _ -> receiveDone.complete(Unit) },
        )

        try {
            fakeTcpClient.emitInbound("SHORT".toByteArray(StandardCharsets.US_ASCII))
            withTimeout(3.seconds) { receiveDone.await() }

            assertEquals(1, published.size)
            assertNull(published.first().correlationId)
            assertEquals("SHORT", String(published.first().payload, StandardCharsets.US_ASCII))
        } finally {
            bridge.close()
        }
    }

    private data class PublishedSuccess(
        val queue: String,
        val correlationId: String?,
        val payload: ByteArray,
    )

    private class FakeStatelessTcpClient : FepTcpClient {
        override val name: String = "fake-stateless"
        override val state: StateFlow<ConnectionState> = MutableStateFlow(ConnectionState.CONNECTED)
        override val isConnected: Boolean = true
        override val pendingRequestCount: Int = 0

        val sentPayloads = CopyOnWriteArrayList<ByteArray>()
        @Volatile
        private var inboundListener: ((ByteArray) -> Unit)? = null

        override fun start() = Unit
        override suspend fun awaitConnected(timeout: Duration) = Unit

        override suspend fun send(payload: ByteArray, timeout: Duration?): ByteArray =
            error("Stateful send() must not be invoked in Stateless mode")

        override suspend fun send(correlationId: String, payload: ByteArray, timeout: Duration?): ByteArray =
            error("Stateful send() must not be invoked in Stateless mode")

        override suspend fun sendFireAndForget(payload: ByteArray) {
            sentPayloads.add(payload.copyOf())
        }

        override fun setInboundMessageListener(listener: ((ByteArray) -> Unit)?) {
            inboundListener = listener
        }

        fun emitInbound(payload: ByteArray) {
            inboundListener?.invoke(payload)
        }

        override suspend fun stop() = Unit
        override fun close() = Unit
    }

    private fun fakeTextMessage(text: String): TextMessage =
        Proxy.newProxyInstance(
            TextMessage::class.java.classLoader,
            arrayOf(TextMessage::class.java),
        ) { _, method, _ ->
            when (method.name) {
                "getText" -> text
                "toString" -> "FakeTextMessage($text)"
                else -> null
            }
        } as TextMessage
}
