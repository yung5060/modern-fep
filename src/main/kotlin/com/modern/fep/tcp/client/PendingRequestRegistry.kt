package com.modern.fep.tcp.client

import com.modern.fep.tcp.exception.FepDuplicateCorrelationIdException
import kotlinx.coroutines.CompletableDeferred
import java.util.concurrent.ConcurrentHashMap

/**
 * 상시 TCP 연결 위에서 동시 송신된 다수 요청의 응답 대기 상태([CompletableDeferred])를
 * 거래고유번호(Correlation ID) 기준으로 관리하는 동시성 안전 레지스트리.
 */
class PendingRequestRegistry {

    private val pending = ConcurrentHashMap<String, CompletableDeferred<ByteArray>>()

    /**
     * 현재 응답 대기 중인 요청 수.
     */
    val size: Int
        get() = pending.size

    /**
     * 요청 송신 직전에 거래고유번호와 [CompletableDeferred]를 등록한다.
     *
     * @throws FepDuplicateCorrelationIdException 동일한 거래고유번호가 이미 대기 중인 경우
     */
    fun register(correlationId: String): CompletableDeferred<ByteArray> {
        val deferred = CompletableDeferred<ByteArray>()
        val existing = pending.putIfAbsent(correlationId, deferred)
        if (existing != null) {
            throw FepDuplicateCorrelationIdException(correlationId)
        }
        return deferred
    }

    /**
     * 대외기관으로부터 응답 전문을 수신했을 때 일치하는 대기 요청을 완료시킨다.
     *
     * @return 매칭되는 대기 요청이 존재하여 완료되었으면 `true`, 이미 타임아웃되었거나 알 수 없는 ID이면 `false`
     */
    fun complete(correlationId: String, response: ByteArray): Boolean {
        val deferred = pending.remove(correlationId) ?: return false
        return deferred.complete(response)
    }

    /**
     * 타임아웃·취소·송신 실패 시 자신이 등록한 인스턴스([expected])만 안전하게 제거한다.
     * 동일 ID가 이후 새 요청에 재사용되었을 때 새 요청을 잘못 삭제하는 경합을 방지한다.
     */
    fun remove(correlationId: String, expected: CompletableDeferred<ByteArray>): Boolean =
        pending.remove(correlationId, expected)

    /**
     * 소켓 단절 또는 클라이언트 종료 시 현재 대기 중인 모든 요청을 즉시 예외로 실패 처리(Fail-Fast)한다.
     *
     * @return 실패 처리된 대기 요청 수
     */
    fun failAll(cause: Throwable): Int {
        var failedCount = 0
        for (key in pending.keys.toList()) {
            val deferred = pending.remove(key) ?: continue
            if (deferred.completeExceptionally(cause)) {
                failedCount++
            }
        }
        return failedCount
    }
}
