package com.meepio.middleware.rpc.transport.grpc;

import com.meepio.middleware.rpc.protocol.AttachmentsCodec;
import com.meepio.middleware.rpc.protocol.DefaultAttachmentsCodec;
import com.meepio.middleware.rpc.protocol.DefaultFrameCodec;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameCodec;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;

/**
 * Frame ↔ gRPC message body 适配器。
 * <p>
 * 设计取舍：不重新实现 gRPC HTTP/2 帧层，而是把统一 Frame 模型序列化后整体塞进 gRPC
 * unary/stream 消息体。gRPC 自带 5B 长度前缀（1B compressed flag + 4B length），
 * 我们复用自研 DefaultFrameCodec（34B 头 + body + attachments）作为消息净荷。
 * <p>
 * 这样上层 RpcServer/RpcClient 只认 Frame，双栈完全等价；conformance 测试可对比两栈
 * 在相同 Frame 输入下的行为是否一致。
 * <p>
 * 净荷布局：[frameBytes(变长)] = DefaultFrameCodec 输出（34B 头 + body + attachments）。
 */
public class GrpcFrameAdapter {

    private final FrameCodec frameCodec;

    public GrpcFrameAdapter() {
        this(new DefaultFrameCodec());
    }

    public GrpcFrameAdapter(FrameCodec frameCodec) {
        this.frameCodec = frameCodec;
    }

    /** Frame -> byte[]（作为 gRPC 消息体） */
    public byte[] encode(Frame frame) {
        ByteBuf buf = Unpooled.buffer();
        try {
            frameCodec.encode(frame, buf);
            byte[] out = new byte[buf.readableBytes()];
            buf.readBytes(out);
            return out;
        } finally {
            buf.release();
        }
    }

    /** gRPC 消息体 -> Frame */
    public Frame decode(byte[] payload) {
        ByteBuf buf = Unpooled.wrappedBuffer(payload);
        try {
            return frameCodec.decode(buf);
        } finally {
            buf.release();
        }
    }
}
