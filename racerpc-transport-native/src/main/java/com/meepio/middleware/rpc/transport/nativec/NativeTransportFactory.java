package com.meepio.middleware.rpc.transport.nativec;

import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.transport.Transport;
import com.meepio.middleware.rpc.transport.TransportFactory;
import com.meepio.middleware.rpc.transport.TransportServer;

/**
 * 自研协议栈 Transport 工厂。
 */
public class NativeTransportFactory implements TransportFactory {

    public static final long DEFAULT_HEARTBEAT_INTERVAL_MILLIS = 30_000;
    public static final long DEFAULT_HEARTBEAT_TIMEOUT_MILLIS = 5000;
    private final long intervalMillis;
    private final long timeoutMillis;

    public NativeTransportFactory() {
        this(DEFAULT_HEARTBEAT_INTERVAL_MILLIS, DEFAULT_HEARTBEAT_TIMEOUT_MILLIS);
    }

    public NativeTransportFactory(long intervalMillis, long timeoutMillis) {
        if (intervalMillis < 0 || timeoutMillis <= 0) {
            throw new IllegalArgumentException("heartbeat requires interval >= 0 and timeout > 0");
        }
        this.intervalMillis = intervalMillis;
        this.timeoutMillis = timeoutMillis;
    }

    @Override
    public Transport createClient(InstanceInfo instance) {
        NativeTransport transport = new NativeTransport(instance, intervalMillis, timeoutMillis);
        try {
            transport.connect();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("connect interrupted", e);
        }
        return transport;
    }

    @Override
    public TransportServer createServer(int port) {
        return new NativeTransportServer();
    }

    @Override
    public String type() {
        return "native";
    }
}
