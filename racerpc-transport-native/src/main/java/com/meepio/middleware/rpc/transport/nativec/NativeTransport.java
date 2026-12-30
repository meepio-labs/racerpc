package com.meepio.middleware.rpc.transport.nativec;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.CompressionConfig;
import com.meepio.middleware.rpc.protocol.DefaultFrameCodec;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.transport.Transport;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.timeout.IdleStateHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLParameters;
import java.util.function.Consumer;

/**
 * 自研协议栈客户端 Transport（Netty）。
 */
public class NativeTransport implements Transport {

    private static final Logger log = LoggerFactory.getLogger(NativeTransport.class);

    /** 同步 connect() 兼容入口使用的默认建连超时（毫秒）。 */
    private static final long DEFAULT_CONNECT_TIMEOUT_MILLIS = 2000L;

    /** 所有客户端连接共享同一个 EventLoopGroup，避免每次 new 导致线程泄漏与旧 channel 响应丢失 */
    private static final EventLoopGroup SHARED_GROUP = new NioEventLoopGroup(2);

    private final InstanceInfo instance;
    private Channel channel;
    private final ConcurrentMap<String, Consumer<Frame>> frameCallbacks = new ConcurrentHashMap<String, Consumer<Frame>>();
    private final AtomicInteger streamSeq = new AtomicInteger(1);
    private final java.util.concurrent.atomic.AtomicInteger reconnectCount = new java.util.concurrent.atomic.AtomicInteger();

    private final long intervalMillis;
    private final long timeoutMillis;
    private final SslContext sslContext;
    private final String tlsServerName;
    private final boolean verifyTlsPeer;
    private final CompressionConfig compression;

    public NativeTransport(InstanceInfo instance) {
        this(instance, NativeTransportFactory.DEFAULT_HEARTBEAT_INTERVAL_MILLIS,
                NativeTransportFactory.DEFAULT_HEARTBEAT_TIMEOUT_MILLIS, null);
    }

    NativeTransport(InstanceInfo instance, long intervalMillis, long timeoutMillis) {
        this(instance, intervalMillis, timeoutMillis, null);
    }

    NativeTransport(InstanceInfo instance, long intervalMillis, long timeoutMillis, SslContext sslContext) {
        this(instance, intervalMillis, timeoutMillis, sslContext, null);
    }

    NativeTransport(InstanceInfo instance, long intervalMillis, long timeoutMillis,
                    SslContext sslContext, String tlsServerName) {
        this(instance, intervalMillis, timeoutMillis, sslContext, tlsServerName, true);
    }

    NativeTransport(InstanceInfo instance, long intervalMillis, long timeoutMillis,
                    SslContext sslContext, String tlsServerName, boolean verifyTlsPeer) {
        this(instance, intervalMillis, timeoutMillis, sslContext, tlsServerName, verifyTlsPeer,
                CompressionConfig.none());
    }

    NativeTransport(InstanceInfo instance, long intervalMillis, long timeoutMillis,
                    SslContext sslContext, String tlsServerName, boolean verifyTlsPeer,
                    CompressionConfig compression) {
        this.instance = instance;
        this.intervalMillis = intervalMillis;
        this.timeoutMillis = timeoutMillis;
        this.sslContext = sslContext;
        this.tlsServerName = tlsServerName;
        this.verifyTlsPeer = verifyTlsPeer;
        this.compression = compression == null ? CompressionConfig.none() : compression;
    }

    public int getReconnectCount() {
        return reconnectCount.get();
    }

    public synchronized void connect() throws InterruptedException {
        try {
            connectAsync(DEFAULT_CONNECT_TIMEOUT_MILLIS).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw e;
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException) throw (RuntimeException) cause;
            throw new RuntimeException("connect failed: " + instance.address(), cause);
        }
    }

    /** 异步建连（Netty connect + CONNECT_TIMEOUT_MILLIS），不阻塞调用线程。 */
    public CompletableFuture<Void> connectAsync(long connectTimeoutMillis) {
        Bootstrap b = new Bootstrap();
        b.group(SHARED_GROUP)
                .channel(NioSocketChannel.class)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (int) Math.max(1L, connectTimeoutMillis))
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) throws Exception {
                        if (sslContext != null) {
                            SslHandler handler = sslContext.newHandler(ch.alloc(),
                                    tlsServerName == null ? instance.getHost() : tlsServerName,
                                    instance.getPort());
                            if (verifyTlsPeer) {
                                // Netty 4.1.108 的 SslContextBuilder 尚无 endpointIdentificationAlgorithm。
                                // 直接配置 SSLEngine，既兼容当前依赖版本，也覆盖 JDK8 的 HTTPS 主机名校验。
                                SSLParameters parameters = handler.engine().getSSLParameters();
                                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                                handler.engine().setSSLParameters(parameters);
                            }
                            ch.pipeline().addLast(handler);
                        }
                        ch.pipeline().addLast(new FrameDecoder(
                                new DefaultFrameCodec(compression, FrameDecoder.UNKNOWN_FRAME_WARN)));
                        ch.pipeline().addLast(new FrameEncoder(new DefaultFrameCodec(compression)));
                        if (intervalMillis > 0) {
                            ch.pipeline().addLast(new IdleStateHandler(
                                    intervalMillis, 0, 0, TimeUnit.MILLISECONDS));
                        }
                        ch.pipeline().addLast(new NativeHeartbeatHandler(timeoutMillis));
                        ch.pipeline().addLast(new NativeChannelInboundHandler(frameCallbacks));
                    }
                });
        CompletableFuture<Void> promise = new CompletableFuture<Void>();
        b.connect(instance.getHost(), instance.getPort()).addListener((ChannelFutureListener) future -> {
            if (future.isSuccess()) {
                this.channel = future.channel();
                log.info("connected to {}", instance.address());
                promise.complete(null);
            } else {
                promise.completeExceptionally(future.cause());
            }
        });
        return promise;
    }

    @Override
    public void send(Frame frame) {
        write(frame).addListener(f -> {
            if (!f.isSuccess()) log.warn("RACE write failed for reqId={}", frame.getRequestId(), f.cause());
        });
    }

    @Override
    public void send(Frame frame, Consumer<Throwable> onWriteFailure) {
        write(frame).addListener(f -> {
            if (!f.isSuccess()) onWriteFailure.accept(f.cause());
        });
    }

    @Override
    public boolean awaitWritable(long timeoutMillis) throws InterruptedException {
        Channel current = channel;
        if (current == null || !current.isActive()) {
            return false;
        }
        if (current.isWritable()) {
            return true;
        }
        if (timeoutMillis <= 0) {
            return false;
        }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (true) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                return current.isWritable();
            }
            Thread.sleep(Math.min(2L, Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remaining))));
            if (!current.isActive()) {
                return false;
            }
            if (current.isWritable()) {
                return true;
            }
        }
    }

    private ChannelFuture write(Frame frame) {
        // 连接生命周期由 RpcClient.getOrCreateTransport 统一管理（synchronized）。
        // send 不再自行重连——非受控重连会导致多 EventLoopGroup 泄漏、旧 channel 响应丢失。
        // channel 不活跃时直接抛异常，由上层 Failover/重试逻辑处理。
        if (channel == null || !channel.isActive()) {
            reconnectCount.incrementAndGet();
            throw new IllegalStateException("channel not active for " + instance.address()
                    + ", reconnect should be managed by RpcClient");
        }
        return channel.writeAndFlush(frame);
    }

    @Override
    public void onFrame(Consumer<Frame> callback) {
        // 支持多回调：每个注册的回调都会收到入站帧（RpcClient 只在首次连接时注册一次，
        // 内部按 requestId 路由到 pending future，并发安全）。用 list 避免后注册覆盖先注册。
        frameCallbacks.put("cb-" + callback.hashCode(), callback);
    }

    @Override
    public int openStream(InvocationContext ctx) {
        return streamSeq.getAndIncrement();
    }

    @Override
    public void closeStream(int streamId, boolean abnormal) {
        // unary 不使用
    }

    @Override
    public void onDisconnect(Runnable callback) {
        channel.closeFuture().addListener(done -> callback.run());
    }

    @Override
    public boolean isActive() {
        return channel != null && channel.isActive();
    }

    @Override
    public void close() {
        // 只关闭本连接的 channel，共享 EventLoopGroup 不关闭（JVM 关闭时统一回收）
        try {
            if (channel != null) channel.close().sync();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
