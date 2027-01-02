package com.modern.fep.metrics

import com.modern.fep.tcp.client.FepTcpClient
import com.modern.fep.tcp.client.FepTcpClientConfig
import com.modern.fep.tcp.client.HeartbeatConfig
import com.modern.fep.tcp.client.MockExternalInstitutionServer
import com.modern.fep.tcp.client.NettyPersistentTcpClient
import com.modern.fep.tcp.server.FepTcpServer
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.ApplicationContext
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import java.nio.charset.StandardCharsets
import kotlin.time.Duration.Companion.seconds

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class FepPrometheusMetricsIntegrationTest {

    @Autowired
    private lateinit var applicationContext: ApplicationContext

    @Autowired
    private lateinit var tcpClient: FepTcpClient

    @Autowired
    private lateinit var tcpServer: FepTcpServer

    @Test
    fun `Actuator prometheus와 health 엔드포인트에 FEP 당발-타발 커스텀 메트릭과 회선 상태가 정상 노출된다`() {
        runBlocking {
            val webClient = WebTestClient.bindToApplicationContext(applicationContext).build()
            val echoScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

            tcpServer.setInboundFrameListener { frame ->
                echoScope.launch {
                    tcpServer.send(frame.channelId, frame.payload)
                }
            }

            val mockVan = NettyPersistentTcpClient(
                config = FepTcpClientConfig(
                    name = "metrics-mock-van",
                    port = tcpServer.boundPort,
                    heartbeat = HeartbeatConfig(enabled = false),
                ),
            )

            try {
                // 1) 당발 실제 거래 1건 실행 -> client requests & histogram duration 기록
                tcpClient.awaitConnected(5.seconds)
                tcpClient.send("0000004820270102160000001OBMT00000000001PING_OUT".toByteArray(StandardCharsets.US_ASCII))

                // 2) 타발 실제 거래 1건 실행 -> server connections & frames 기록
                mockVan.start()
                mockVan.awaitConnected(5.seconds)
                mockVan.send("0000004720270102160000002VNMT00000000002PING_IN".toByteArray(StandardCharsets.US_ASCII))

                // 3) GET /actuator/health 검증
                webClient.get()
                    .uri("/actuator/health")
                    .exchange()
                    .expectStatus().isOk
                    .expectBody()
                    .jsonPath("$.status").isEqualTo("UP")
                    .jsonPath("$.components.fepTcpClient.status").isEqualTo("UP")
                    .jsonPath("$.components.fepTcpServer.status").isEqualTo("UP")

                // 4) GET /actuator/prometheus 검증
                val scrapeOutput = webClient.get()
                    .uri("/actuator/prometheus")
                    .exchange()
                    .expectStatus().isOk
                    .expectBody(String::class.java)
                    .returnResult()
                    .responseBody

                assertNotNull(scrapeOutput)
                val body = scrapeOutput!!

                assertTrue(body.contains("fep_tcp_client_connected"), "Missing fep_tcp_client_connected")
                assertTrue(body.contains("fep_tcp_client_pending_requests"), "Missing fep_tcp_client_pending_requests")
                assertTrue(body.contains("fep_tcp_client_requests_total"), "Missing fep_tcp_client_requests_total")
                assertTrue(
                    body.contains("fep_tcp_client_request_duration_seconds_bucket"),
                    "Missing histogram bucket for P50/P95/P99 latency",
                )
                assertTrue(body.contains("fep_tcp_server_running"), "Missing fep_tcp_server_running")
                assertTrue(body.contains("fep_tcp_server_active_connections"), "Missing fep_tcp_server_active_connections")
                assertTrue(body.contains("fep_tcp_server_frames_total"), "Missing fep_tcp_server_frames_total")
                assertTrue(body.contains("jvm_memory_used_bytes"), "Missing standard JVM metrics")
                assertTrue(body.contains("application=\"modern-fep\""), "Missing common application tag")
            } finally {
                tcpServer.setInboundFrameListener(null)
                mockVan.stop()
                echoScope.cancel()
            }
        }
    }

    companion object {
        private lateinit var mockServer: MockExternalInstitutionServer
        private var mockServerPort: Int = 0

        @JvmStatic
        @BeforeAll
        fun startMockServer() {
            mockServer = MockExternalInstitutionServer()
            mockServerPort = mockServer.start(0)
        }

        @JvmStatic
        @AfterAll
        fun stopMockServer() {
            mockServer.close()
        }

        @JvmStatic
        @DynamicPropertySource
        fun registerProperties(registry: DynamicPropertyRegistry) {
            registry.add("fep.tcp.client.enabled") { "true" }
            registry.add("fep.tcp.client.name") { "metrics-test-client" }
            registry.add("fep.tcp.client.host") { "127.0.0.1" }
            registry.add("fep.tcp.client.port") { mockServerPort }
            registry.add("fep.tcp.client.heartbeat.enabled") { "false" }

            registry.add("fep.tcp.server.enabled") { "true" }
            registry.add("fep.tcp.server.name") { "metrics-test-server" }
            registry.add("fep.tcp.server.host") { "127.0.0.1" }
            registry.add("fep.tcp.server.port") { "0" }
            registry.add("fep.tcp.server.reader-idle-timeout") { "0s" }
        }
    }
}
