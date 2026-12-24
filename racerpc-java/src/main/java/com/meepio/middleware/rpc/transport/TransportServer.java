package com.meepio.middleware.rpc.transport;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.function.Consumer;

/**
 * 服务端传输 SPI。
 */
public interface TransportServer {

    /** Default inbound connection cap shared by the Java, Go, Python and Node providers. */
    int DEFAULT_MAX_CONNECTIONS = 10_000;

    /** Report +1 on connection establishment and -1 on termination. */
    default void onConnectionChange(java.util.function.BiConsumer<String, Integer> observer) { }

    /** Observe inbound connections that have closed. Transports without connection context may ignore it. */
    default void onConnectionClosed(Consumer<Object> observer) { }

    /** Cap concurrently accepted inbound connections. Values <= 0 disable the cap. */
    default void setMaxConnections(int maxConnections) { }

    /**
     * 设置出站写缓冲的高/低水位（字节）。低水位用于恢复可写状态，高水位以上视为不可写。
     * 只影响支持写队列的传输，须在 bind 前调用。
     */
    default void setWriteBufferWaterMark(int low, int high) { }

    void bind(int port, Consumer<Frame> onFrame);

    void shutdownGracefully();

    int boundPort();

    boolean isActive();
}
