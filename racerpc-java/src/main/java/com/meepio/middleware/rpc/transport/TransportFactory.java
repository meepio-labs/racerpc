package com.meepio.middleware.rpc.transport;

import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.function.Consumer;

/**
 * 传输层工厂 SPI。按配置创建 native/grpc 实现。
 */
public interface TransportFactory {

    Transport createClient(InstanceInfo instance);

    TransportServer createServer(int port);

    String type();   // native | grpc

    /**
     * 返回应用了 TLS 配置的同等工厂。适配器不支持 TLS 时直接拒绝启动，避免静默降级成明文。
     */
    default TransportFactory withTls(TlsSettings tls) {
        if (tls != null && tls.isEnabled()) {
            throw new IllegalArgumentException(type() + " transport does not support TLS");
        }
        return this;
    }
}
