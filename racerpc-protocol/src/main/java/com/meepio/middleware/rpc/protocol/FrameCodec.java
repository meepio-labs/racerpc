package com.meepio.middleware.rpc.protocol;

import io.netty.buffer.ByteBuf;

/**
 * 协议帧编解码 SPI。
 */
public interface FrameCodec {

    /** Frame 编码为 ByteBuf（含 magic + 定长头 + body + attachments） */
    void encode(Frame frame, ByteBuf out);

    /** 从 ByteBuf 解码出 Frame，长度不足返回 null（半包） */
    Frame decode(ByteBuf in);
}
