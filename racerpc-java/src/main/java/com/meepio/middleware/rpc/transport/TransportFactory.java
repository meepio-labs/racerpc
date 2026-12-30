package com.meepio.middleware.rpc.transport;

import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 传输层工厂 SPI。按配置创建 native/grpc 实现。
 */
public interface TransportFactory {

    Transport createClient(InstanceInfo instance);

    /**
     * 异步创建并连接客户端 Transport。
     *
     * <p>默认实现把同步 {@link #createClient(InstanceInfo)} 提交到共享有界线程池执行，
     * 保持旧实现（自定义 TransportFactory / 测试 fake）兼容。内置实现应覆盖为真正的异步连接
     * （例如 native 使用 Netty 异步 connect + 连接超时），避免占用调用线程。</p>
     */
    default CompletableFuture<Transport> createClientAsync(InstanceInfo instance) {
        return CompletableFuture.supplyAsync(() -> createClient(instance), ConnectExecutors.SHARED);
    }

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

    /** 默认异步建连使用的共享有界线程池（daemon）。 */
    final class ConnectExecutors {
        private static final int THREADS = Math.max(2, Math.min(8, Runtime.getRuntime().availableProcessors()));
        static final ExecutorService SHARED = Executors.newFixedThreadPool(THREADS, new ThreadFactory() {
            private final AtomicInteger seq = new AtomicInteger();
            @Override
            public Thread newThread(Runnable r) {
                Thread t = new Thread(r, "rpc-connect-" + seq.incrementAndGet());
                t.setDaemon(true);
                return t;
            }
        });

        private ConnectExecutors() {
        }
    }
}

