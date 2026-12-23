package com.meepio.middleware.rpc.transport;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.function.Consumer;

/**
 * 传输层 SPI（协议无关）。只产出/消费统一 Frame。
 */
public interface Transport {

    /** 发送一帧 */
    void send(Frame frame);

    /** 支持异步写的传输通过回调报告写失败。调用方也须处理同步异常。 */
    default void send(Frame frame, Consumer<Throwable> onWriteFailure) {
        send(frame);
    }

    /** 注册入站帧回调 */
    void onFrame(Consumer<Frame> callback);

    /** 流式：建立 stream，返回 streamId（unary 调用 streamId 用 requestId 低 32 位） */
    int openStream(InvocationContext ctx);

    /** 流式：关闭 stream */
    void closeStream(int streamId, boolean abnormal);

    /** Invoke when this transport permanently disconnects. */
    default void onDisconnect(Runnable callback) { }

    boolean isActive();

    void close();
}
