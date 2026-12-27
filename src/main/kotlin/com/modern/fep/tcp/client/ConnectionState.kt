package com.modern.fep.tcp.client

/**
 * 대외기관 연결 유지형 TCP Client의 연결 상태.
 */
enum class ConnectionState {
    /** 시작 전이거나 재연결 한도 초과 등으로 연결이 종료된 비활성 상태 */
    DISCONNECTED,

    /** 최초 소켓 연결 수립 시도 중 */
    CONNECTING,

    /** 소켓 연결이 수립되어 전문 송수신이 가능한 정상 상태 */
    CONNECTED,

    /** 연결 단절 또는 접속 실패 후 지수 백오프로 재연결 시도 중 */
    RECONNECTING,

    /** 명시적으로 종료(stop/close)되어 더 이상 재연결하지 않는 최종 상태 */
    CLOSED,
}
