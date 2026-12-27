package com.modern.fep.tcp.client

import kotlinx.coroutines.flow.StateFlow
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * 대외기관 접속용 TCP/IP 연결 유지형(Persistent) 클라이언트 인터페이스.
 */
interface FepTcpClient : AutoCloseable {
    /** 클라이언트 식별 이름 */
    val name: String

    /** 실시간 연결 상태 스트림 */
    val state: StateFlow<ConnectionState>

    /** 현재 연결 상태 스냅샷 */
    val currentState: ConnectionState
        get() = state.value

    /** 현재 활성 TCP 소켓이 연결되어 송수신 가능한지 여부 */
    val isConnected: Boolean

    /** 현재 응답을 대기 중인 인플라이트(in-flight) 요청 개수 */
    val pendingRequestCount: Int

    /**
     * 대외기관 TCP 연결 수립 및 연결 유지 루프를 비동기로 시작한다.
     * 이미 시작된 상태에서 다시 호출해도 안전(idempotent)하다.
     */
    fun start()

    /**
     * 연결 상태가 [ConnectionState.CONNECTED]가 될 때까지 지정된 시간 동안 비동기 대기한다.
     *
     * @throws com.modern.fep.tcp.exception.FepConnectionClosedException 클라이언트가 종료된 경우
     * @throws com.modern.fep.tcp.exception.FepNotConnectedException 제한 시간 내 연결되지 않은 경우
     */
    suspend fun awaitConnected(timeout: Duration = 10.seconds)

    /**
     * 요청 전문 페이로드를 송신하고, [com.modern.fep.tcp.protocol.CorrelationIdExtractor]로 추출한
     * 거래고유번호에 일치하는 응답 전문을 비동기로 수신하여 반환한다.
     *
     * @param payload 프레이밍 헤더를 제외한 순수 전문 본문 바이트 배열
     * @param timeout 요청별 응답 타임아웃 (null이면 클라이언트 기본 `requestTimeout` 사용)
     */
    suspend fun send(payload: ByteArray, timeout: Duration? = null): ByteArray

    /**
     * 거래고유번호([correlationId])를 명시적으로 지정해 요청 전문을 송신하고 응답을 비동기 대기한다.
     *
     * @param correlationId 요청과 응답을 매칭할 거래고유번호
     * @param payload 프레이밍 헤더를 제외한 순수 전문 본문 바이트 배열
     * @param timeout 요청별 응답 타임아웃 (null이면 클라이언트 기본 `requestTimeout` 사용)
     */
    suspend fun send(correlationId: String, payload: ByteArray, timeout: Duration? = null): ByteArray

    /**
     * GUID/거래고유번호 인메모리 바인딩 및 응답 대기 없이 전문 페이로드를 TCP 소켓으로 송신한다(Stateless Fire-and-Forget).
     *
     * 송·수신 완전 분리(패턴 1) 구조에서 송신 전용 경로가 사용하며,
     * 대외기관으로부터 돌아오는 응답은 [setInboundMessageListener]로 독립 수신된다.
     *
     * @param payload 프레이밍 헤더를 제외한 순수 전문 본문 바이트 배열
     * @throws com.modern.fep.tcp.exception.FepNotConnectedException 소켓이 연결되어 있지 않은 경우
     * @throws com.modern.fep.tcp.exception.FepConnectionClosedException 클라이언트가 종료되었거나 송신 중 단절된 경우
     */
    suspend fun sendFireAndForget(payload: ByteArray)

    /**
     * 대외기관으로부터 수신된 비-Heartbeat 전문을 전달받을 인바운드 리스너를 등록한다.
     *
     * 리스너는 Netty EventLoop 스레드에서 호출되므로 내부에서 블로킹 I/O를 수행하지 않고
     * 별도의 수신 전용 스레드 풀이나 비동기 채널로 위임해야 한다.
     */
    fun setInboundMessageListener(listener: ((ByteArray) -> Unit)?)

    /**
     * 진행 중인 재연결 루프, 활성 소켓, Netty EventLoopGroup을 비동기로 우아하게 종료한다.
     */
    suspend fun stop()
}
