package com.modern.fep.txlog

/**
 * FEP 대외 송수신 거래 원문 로그를 비동기 발행하는 추상화.
 *
 * 온라인 거래 무영향 원칙:
 * - [publish]는 Netty EventLoop 등 온라인 거래 스레드에서 직접 호출되므로 절대 블로킹하거나
 *   예외를 전파하지 않고 O(1)로 즉시 반환해야 한다.
 * - 버퍼 포화 또는 브로커 장애 시 로그를 폐기(Drop)하고 `false`를 반환한다.
 */
interface FepTxLogPublisher {
    fun publish(event: FepTxLogEvent): Boolean

    companion object {
        val NOOP: FepTxLogPublisher = object : FepTxLogPublisher {
            override fun publish(event: FepTxLogEvent): Boolean = true
        }
    }
}
