package com.modern.fep.tcp.client

import io.netty.channel.Channel
import io.netty.channel.ChannelFuture
import io.netty.util.concurrent.Future
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

/**
 * Netty 비동기 연결 [ChannelFuture]를 코루틴으로 중단 대기한다.
 * 대기 중 코루틴이 취소되면 연결 시도를 취소하고, 경합으로 이미 열린 채널이 있다면 즉시 닫는다.
 */
internal suspend fun ChannelFuture.awaitConnect(): Channel = suspendCancellableCoroutine { cont ->
    cont.invokeOnCancellation {
        cancel(false)
        if (isSuccess) {
            channel().close()
        }
    }
    addListener { future ->
        val channelFuture = future as ChannelFuture
        when {
            channelFuture.isSuccess -> {
                if (cont.isActive) {
                    cont.resume(channelFuture.channel())
                } else {
                    channelFuture.channel().close()
                }
            }

            channelFuture.isCancelled -> {
                if (cont.isActive) {
                    cont.cancel()
                }
            }

            else -> {
                if (cont.isActive) {
                    cont.resumeWithException(channelFuture.cause() ?: IllegalStateException("TCP connect failed"))
                }
            }
        }
    }
}

/**
 * Netty 비동기 송신/종료 [ChannelFuture]의 완료를 코루틴으로 중단 대기한다.
 */
internal suspend fun ChannelFuture.awaitChannelFuture(): Unit = suspendCancellableCoroutine { cont ->
    addListener { future ->
        val channelFuture = future as ChannelFuture
        when {
            channelFuture.isSuccess -> {
                if (cont.isActive) cont.resume(Unit)
            }

            channelFuture.isCancelled -> {
                if (cont.isActive) cont.cancel()
            }

            else -> {
                if (cont.isActive) {
                    cont.resumeWithException(channelFuture.cause() ?: IllegalStateException("Channel operation failed"))
                }
            }
        }
    }
}

/**
 * Netty 범용 [Future] (예: EventLoopGroup graceful shutdown) 완료를 코루틴으로 중단 대기한다.
 */
internal suspend fun <T> Future<T>.awaitNetty(): T = suspendCancellableCoroutine { cont ->
    addListener { future ->
        @Suppress("UNCHECKED_CAST")
        val typedFuture = future as Future<T>
        when {
            typedFuture.isSuccess -> {
                if (cont.isActive) cont.resume(typedFuture.now)
            }

            typedFuture.isCancelled -> {
                if (cont.isActive) cont.cancel()
            }

            else -> {
                if (cont.isActive) {
                    cont.resumeWithException(typedFuture.cause() ?: IllegalStateException("Netty future failed"))
                }
            }
        }
    }
}
