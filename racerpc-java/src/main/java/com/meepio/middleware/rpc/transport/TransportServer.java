package com.meepio.middleware.rpc.transport;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.function.Consumer;

/**
 * 服务端传输 SPI。
 */
public interface TransportServer {

    /** Report +1 on connection establishment and -1 on termination. */
    default void onConnectionChange(java.util.function.BiConsumer<String, Integer> observer) { }

    void bind(int port, Consumer<Frame> onFrame);

    void shutdownGracefully();

    int boundPort();

    boolean isActive();
}
