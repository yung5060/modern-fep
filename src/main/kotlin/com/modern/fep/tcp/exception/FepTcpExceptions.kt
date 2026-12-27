package com.modern.fep.tcp.exception

import kotlin.time.Duration

/**
 * FEP TCP/IP 통신 계층의 최상위 예외.
 */
open class FepTcpException(
    message: String,
    cause: Throwable? = null,
) : RuntimeException(message, cause)

/**
 * 대외기관 TCP 소켓이 아직 연결되지 않았거나 재연결 대기 중일 때 요청을 시도한 경우 발생한다.
 */
class FepNotConnectedException(
    message: String = "FEP TCP client is not connected.",
    cause: Throwable? = null,
) : FepTcpException(message, cause)

/**
 * 요청 송신 도중 또는 응답 대기 중 TCP 소켓 연결이 끊어졌을 때(Fail-Fast) 발생한다.
 */
class FepConnectionClosedException(
    message: String = "FEP TCP connection was closed while waiting for response.",
    cause: Throwable? = null,
) : FepTcpException(message, cause)

/**
 * 지정된 응답 대기 시간 내에 대외기관으로부터 응답 전문을 수신하지 못한 경우 발생한다.
 */
class FepRequestTimeoutException(
    val correlationId: String,
    val timeout: Duration,
    cause: Throwable? = null,
) : FepTcpException(
    message = "FEP TCP request timed out after $timeout (correlationId=$correlationId).",
    cause = cause,
)

/**
 * 동일한 거래고유번호(Correlation ID)로 이미 응답 대기 중인 요청이 존재할 때 발생한다.
 */
class FepDuplicateCorrelationIdException(
    val correlationId: String,
) : FepTcpException(
    message = "Duplicate in-flight correlationId detected: $correlationId",
)

/**
 * 전문 프레이밍 인코딩/디코딩 또는 거래고유번호 추출 과정에서 프로토콜 규격 위반이 발생한 경우.
 */
class FepFrameException(
    message: String,
    cause: Throwable? = null,
) : FepTcpException(message, cause)
