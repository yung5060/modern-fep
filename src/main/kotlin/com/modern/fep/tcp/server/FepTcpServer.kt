package com.modern.fep.tcp.server

import kotlinx.coroutines.flow.StateFlow

/**
 * 대외기관/VAN의 상시 TCP 연결을 수용하는 타발(Inbound) FEP TCP Server 인터페이스.
 */
interface FepTcpServer : AutoCloseable {
    /** 서버 식별 이름 */
    val name: String

    /** 실제 바인딩된 로컬 포트 (`port=0` 설정 시 기동 후 할당된 포트 반환) */
    val boundPort: Int

    /** 실시간 서버 상태 스트림 */
    val state: StateFlow<TcpServerState>

    /** 현재 서버가 기동 중인지 여부 */
    val isRunning: Boolean
        get() = state.value == TcpServerState.RUNNING

    /** 현재 상시 연결되어 있는 대외기관/VAN 클라이언트 소켓 수 */
    val activeConnectionCount: Int

    /** 현재 활성화된 클라이언트 채널 ID 스냅샷 */
    fun activeChannelIds(): Set<String>

    /**
     * TCP Server를 비동기로 바인딩하여 대외기관/VAN 접속 수용을 시작한다.
     */
    suspend fun start()

    /**
     * Spring `SmartLifecycle` 등 비-코루틴 수명주기 훅에서 서버를 기동한다.
     */
    fun startSync()

    /**
     * 지정된 [channelId]의 대외기관/VAN 소켓으로 응답(또는 통지) 전문을 비동기 송신한다.
     *
     * @throws com.modern.fep.tcp.exception.FepNotConnectedException 해당 채널이 존재하지 않거나 비활성인 경우
     * @throws com.modern.fep.tcp.exception.FepConnectionClosedException 송신 도중 소켓이 단절된 경우
     */
    suspend fun send(channelId: String, payload: ByteArray)

    /**
     * 응답 전문 송신과 함께 STATEFUL 브리지가 측정한 거래 소요시간(ms)을 비동기 거래 로그 메타데이터로 전달한다.
     */
    suspend fun send(channelId: String, payload: ByteArray, elapsedMs: Long?) {
        send(channelId, payload)
    }

    /**
     * 대외기관/VAN 소켓으로부터 비-Heartbeat 전문을 수신할 리스너를 등록한다.
     * Netty EventLoop 스레드에서 호출되므로 내부에서 블로킹 I/O를 수행하지 않고 별도 파이프라인으로 위임해야 한다.
     */
    fun setInboundFrameListener(listener: ((InboundTcpFrame) -> Unit)?)

    /**
     * 대외기관/VAN 소켓이 종료되었을 때 통지받을 리스너를 등록한다.
     */
    fun setChannelInactiveListener(listener: ((channelId: String) -> Unit)?)

    /**
     * 서버 소켓, 활성 클라이언트 소켓, Netty EventLoopGroup을 비동기로 우아하게 종료한다.
     */
    suspend fun stop()
}
