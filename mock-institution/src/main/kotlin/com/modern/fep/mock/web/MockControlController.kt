package com.modern.fep.mock.web

import com.modern.fep.mock.config.MockInstitutionProperties
import com.modern.fep.mock.core.CoreOutboundTimeoutException
import com.modern.fep.mock.core.MockCoreApprovalSimulator
import com.modern.fep.mock.core.MockCoreStatus
import com.modern.fep.mock.server.MockExternalTcpServer
import com.modern.fep.mock.server.MockServerStatus
import com.modern.fep.mock.van.MockVanStatus
import com.modern.fep.mock.van.MockVanTcpClient
import com.modern.fep.mock.van.VanNotConnectedException
import com.modern.fep.mock.van.VanRequestTimeoutException
import com.modern.fep.mock.van.VanSendResult
import org.springframework.beans.factory.ObjectProvider
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController

data class MockOverallStatusResponse(
    val server: MockServerStatus,
    val vanClient: MockVanStatus,
    val coreSimulator: MockCoreStatus,
)

data class UpdateServerConfigRequest(
    val defaultDelayMs: Long? = null,
    val respondToHeartbeat: Boolean? = null,
)

data class UpdateCoreConfigRequest(
    val defaultDelayMs: Long,
)

data class DisconnectResponse(
    val disconnectedCount: Int,
)

data class VanSendRequest(
    val txId: String? = null,
    val body: String,
    val timeoutMs: Long? = null,
)

data class CoreOutboundSendRequest(
    val txId: String? = null,
    val body: String,
    val timeoutMs: Long? = null,
)

data class FixedTelegramSendRequest(
    val txId: String? = null,
    val interfaceId: String = "CARD_AUT",
    val customerName: String = "홍길동",
    val amount: Long = 50_000L,
    val memo: String = "",
    val timeoutMs: Long? = null,
)

data class ApiErrorResponse(
    val error: String,
    val message: String,
)

/**
 * 홈서버에서 curl / HTTP 클라이언트로 Mock 대외기관 서버·Mock 내부 승인계 상태 제어 및
 * Mock VAN 타발 요청을 손쉽게 발송할 수 있는 WebFlux REST API.
 */
@RestController
@RequestMapping("/api")
class MockControlController(
    private val externalTcpServer: MockExternalTcpServer,
    private val vanTcpClient: MockVanTcpClient,
    private val coreSimulatorProvider: ObjectProvider<MockCoreApprovalSimulator>,
    private val properties: MockInstitutionProperties,
) {

    @GetMapping("/status")
    fun status(): MockOverallStatusResponse {
        val coreStatus = coreSimulatorProvider.ifAvailable?.snapshot() ?: MockCoreStatus(
            enabled = false,
            requestQueue = properties.coreSimulator.requestQueue,
            responseQueue = properties.coreSimulator.responseQueue,
            outboundRequestQueue = properties.coreSimulator.outboundRequestQueue,
            outboundResponseQueue = properties.coreSimulator.outboundResponseQueue,
            defaultDelayMs = properties.coreSimulator.defaultDelayMs,
            receivedRequests = 0,
            sentResponses = 0,
            droppedRequests = 0,
            outboundSentRequests = 0,
            outboundReceivedResponses = 0,
        )
        return MockOverallStatusResponse(
            server = externalTcpServer.snapshot(),
            vanClient = vanTcpClient.snapshot(),
            coreSimulator = coreStatus,
        )
    }

    @PostMapping("/server/config")
    fun updateServerConfig(@RequestBody request: UpdateServerConfigRequest): MockServerStatus =
        externalTcpServer.updateConfig(
            newDelayMs = request.defaultDelayMs,
            newRespondToHeartbeat = request.respondToHeartbeat,
        )

    @PostMapping("/server/disconnect-all")
    fun disconnectAll(): DisconnectResponse = DisconnectResponse(
        disconnectedCount = externalTcpServer.disconnectAll(),
    )

    @PostMapping("/core/config")
    fun updateCoreConfig(@RequestBody request: UpdateCoreConfigRequest): ResponseEntity<Any> {
        val simulator = coreSimulatorProvider.ifAvailable
            ?: return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(ApiErrorResponse("CORE_SIMULATOR_DISABLED", "Mock core approval simulator is disabled."))
        return ResponseEntity.ok(simulator.updateDelay(request.defaultDelayMs))
    }

    @PostMapping("/core/outbound/send")
    suspend fun sendOutboundFromCore(@RequestBody request: CoreOutboundSendRequest): ResponseEntity<Any> {
        val simulator = coreSimulatorProvider.ifAvailable
            ?: return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(ApiErrorResponse("CORE_SIMULATOR_DISABLED", "Mock core approval simulator is disabled."))
        return try {
            ResponseEntity.ok(
                simulator.sendOutboundRequest(
                    txId = request.txId,
                    body = request.body,
                    timeoutMs = request.timeoutMs,
                ),
            )
        } catch (ex: CoreOutboundTimeoutException) {
            ResponseEntity.status(HttpStatus.GATEWAY_TIMEOUT)
                .body(ApiErrorResponse("TIMEOUT", ex.message ?: "Outbound JMS request timed out"))
        }
    }

    @PostMapping("/core/outbound/send-fixed")
    suspend fun sendOutboundFixedFromCore(@RequestBody request: FixedTelegramSendRequest): ResponseEntity<Any> {
        val simulator = coreSimulatorProvider.ifAvailable
            ?: return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(ApiErrorResponse("CORE_SIMULATOR_DISABLED", "Mock core approval simulator is disabled."))
        return try {
            ResponseEntity.ok(
                simulator.sendOutboundFixedRequest(
                    txId = request.txId,
                    interfaceId = request.interfaceId,
                    customerName = request.customerName,
                    amount = request.amount,
                    memo = request.memo,
                    timeoutMs = request.timeoutMs,
                ),
            )
        } catch (ex: CoreOutboundTimeoutException) {
            ResponseEntity.status(HttpStatus.GATEWAY_TIMEOUT)
                .body(ApiErrorResponse("TIMEOUT", ex.message ?: "Outbound fixed JMS request timed out"))
        }
    }

    @PostMapping("/van/send")
    suspend fun sendFromVan(@RequestBody request: VanSendRequest): ResponseEntity<Any> = try {
        val result: VanSendResult = vanTcpClient.send(
            txId = request.txId,
            body = request.body,
            timeoutMs = request.timeoutMs,
        )
        ResponseEntity.ok(result)
    } catch (ex: VanNotConnectedException) {
        ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
            .body(ApiErrorResponse("NOT_CONNECTED", ex.message ?: "VAN client is not connected"))
    } catch (ex: VanRequestTimeoutException) {
        ResponseEntity.status(HttpStatus.GATEWAY_TIMEOUT)
            .body(ApiErrorResponse("TIMEOUT", ex.message ?: "VAN request timed out"))
    }

    @PostMapping("/van/send-fixed")
    suspend fun sendFixedFromVan(@RequestBody request: FixedTelegramSendRequest): ResponseEntity<Any> = try {
        ResponseEntity.ok(
            vanTcpClient.sendFixed(
                txId = request.txId,
                interfaceId = request.interfaceId,
                customerName = request.customerName,
                amount = request.amount,
                memo = request.memo,
                timeoutMs = request.timeoutMs,
            ),
        )
    } catch (ex: VanNotConnectedException) {
        ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
            .body(ApiErrorResponse("NOT_CONNECTED", ex.message ?: "VAN client is not connected"))
    } catch (ex: VanRequestTimeoutException) {
        ResponseEntity.status(HttpStatus.GATEWAY_TIMEOUT)
            .body(ApiErrorResponse("TIMEOUT", ex.message ?: "VAN fixed request timed out"))
    }
}
