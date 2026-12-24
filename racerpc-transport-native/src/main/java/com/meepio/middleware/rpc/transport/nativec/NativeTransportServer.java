package com.meepio.middleware.rpc.transport.nativec;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.CompressionConfig;
import com.meepio.middleware.rpc.protocol.DefaultFrameCodec;
import com.meepio.middleware.rpc.transport.TransportServer;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.handler.ssl.SslContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.Consumer;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 自研协议栈服务端（Netty）。
 */
public class NativeTransportServer implements TransportServer {

    private static final Logger log = LoggerFactory.getLogger(NativeTransportServer.class);

    private EventLoopGroup boss;
    private EventLoopGroup worker;
    private Channel serverChannel;
    private int boundPort;
    private Consumer<Frame> onFrame;
    private Consumer<Frame> sendBackHook;
    private final SslContext sslContext;
    private final CompressionConfig compression;
    private volatile int maxConnections = DEFAULT_MAX_CONNECTIONS;
    private final AtomicInteger activeConnections = new AtomicInteger();
    private int writeBufferLowWaterMark = 32 * 1024;
    private int writeBufferHighWaterMark = 64 * 1024;

    public NativeTransportServer() {
        this(null, CompressionConfig.none());
    }

    public NativeTransportServer(SslContext sslContext) {
        this(sslContext, CompressionConfig.none());
    }

    public NativeTransportServer(SslContext sslContext, CompressionConfig compression) {
        this.sslContext = sslContext;
        this.compression = compression == null ? CompressionConfig.none() : compression;
    }

    public void setSendBackHook(Consumer<Frame> hook) {
        this.sendBackHook = hook;
    }

    @Override
    public void setMaxConnections(int maxConnections) {
        this.maxConnections = maxConnections;
    }

    @Override
    public void setWriteBufferWaterMark(int low, int high) {
        if (isActive()) {
            throw new IllegalStateException("write buffer water mark must be configured before bind");
        }
        if (low < 0 || high <= 0 || low > high) {
            throw new IllegalArgumentException("write buffer water mark requires 0 <= low <= high");
        }
        this.writeBufferLowWaterMark = low;
        this.writeBufferHighWaterMark = high;
    }

    int activeConnections() {
        return activeConnections.get();
    }

    private java.util.function.BiConsumer<String, Integer> connections = (protocol, delta) -> { };

    @Override
    public void onConnectionChange(java.util.function.BiConsumer<String, Integer> observer) {
        this.connections = observer;
    }

    private volatile Consumer<Object> closedConnections = connection -> { };

    @Override
    public void onConnectionClosed(Consumer<Object> observer) {
        this.closedConnections = observer == null ? connection -> { } : observer;
    }

    @Override
    public void bind(int port, Consumer<Frame> onFrame) {
        this.onFrame = onFrame;
        boss = new NioEventLoopGroup(1);
        worker = new NioEventLoopGroup();
        ServerBootstrap b = new ServerBootstrap();
        b.group(boss, worker)
                .channel(NioServerSocketChannel.class)
                .childOption(ChannelOption.WRITE_BUFFER_WATER_MARK,
                        new WriteBufferWaterMark(writeBufferLowWaterMark, writeBufferHighWaterMark))
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) throws Exception {
                        int active = activeConnections.incrementAndGet();
                        if (maxConnections > 0 && active > maxConnections) {
                            activeConnections.decrementAndGet();
                            log.warn("native transport rejected connection, max-connections={} reached", maxConnections);
                            ch.close();
                            return;
                        }
                        connections.accept("native", 1);
                        ch.closeFuture().addListener(done -> {
                            activeConnections.decrementAndGet();
                            connections.accept("native", -1);
                            closedConnections.accept(ch);
                        });
                        if (sslContext != null) {
                            ch.pipeline().addLast(sslContext.newHandler(ch.alloc()));
                        }
                        ch.pipeline().addLast(new FrameDecoder(
                                new DefaultFrameCodec(compression, FrameDecoder.UNKNOWN_FRAME_WARN)));
                        ch.pipeline().addLast(new FrameEncoder(new DefaultFrameCodec(compression)));
                        ch.pipeline().addLast(new NativeHeartbeatHandler(0));
                        NativeReplyChannel.WritabilityMonitor monitor = new NativeReplyChannel.WritabilityMonitor();
                        ch.attr(NativeReplyChannel.MONITOR).set(monitor);
                        ch.pipeline().addLast(new WritabilitySignalHandler(monitor));
                        ch.pipeline().addLast(new ServerFrameHandler(onFrame, sendBackHook));
                    }
                });
        try {
            ChannelFuture f = b.bind(port).sync();
            this.serverChannel = f.channel();
            this.boundPort = ((java.net.InetSocketAddress) serverChannel.localAddress()).getPort();
            log.info("native transport server bound on {}", boundPort);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("bind interrupted", e);
        }
    }

    @Override
    public void shutdownGracefully() {
        try {
            if (serverChannel != null) serverChannel.close().sync();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            if (boss != null) boss.shutdownGracefully();
            if (worker != null) worker.shutdownGracefully();
        }
    }

    @Override
    public int boundPort() {
        return boundPort;
    }

    @Override
    public boolean isActive() {
        return serverChannel != null && serverChannel.isActive();
    }
}
