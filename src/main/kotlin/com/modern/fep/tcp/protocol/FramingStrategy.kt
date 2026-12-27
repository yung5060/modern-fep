package com.modern.fep.tcp.protocol

import io.netty.channel.ChannelInboundHandler
import io.netty.channel.ChannelOutboundHandler

/**
 * TCP 스트림 상에서 전문(Telegram)의 경계를 구분하기 위한 프레이밍 전략 인터페이스.
 *
 * 대외기관별로 길이 헤더 형식(ASCII/Binary), 고정 길이, 구분자(Delimiter) 등
 * 다양한 프레이밍 규격으로 교체할 수 있도록 추상화한다.
 *
 * Netty 디코더는 채널별 상태를 가지므로 매 연결 수립 시 새로운 핸들러 인스턴스를 반환해야 한다.
 */
interface FramingStrategy {
    /**
     * TCP 수신 바이트 스트림([io.netty.buffer.ByteBuf])을 완전한 전문 페이로드([ByteArray])로
     * 복원하는 인바운드 디코더를 생성한다.
     */
    fun createDecoder(): ChannelInboundHandler

    /**
     * 송신 전문 페이로드([ByteArray])에 프레이밍 헤더/트레일러를 붙여
     * [io.netty.buffer.ByteBuf]로 직렬화하는 아웃바운드 인코더를 생성한다.
     */
    fun createEncoder(): ChannelOutboundHandler
}
