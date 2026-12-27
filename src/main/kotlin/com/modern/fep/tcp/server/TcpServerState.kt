package com.modern.fep.tcp.server

/**
 * 타발(Inbound) 대외기관/VAN 접속 수용용 TCP Server의 생명주기 상태.
 */
enum class TcpServerState {
    STOPPED,
    STARTING,
    RUNNING,
    STOPPING,
}
