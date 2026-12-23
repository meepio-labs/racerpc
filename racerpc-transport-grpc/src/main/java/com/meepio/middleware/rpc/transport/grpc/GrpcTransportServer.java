package com.meepio.middleware.rpc.transport.grpc;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.transport.TransportServer;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * gRPC 传输栈服务端实现。
 * <p>
 * 用 NettyServerBuilder 起一个 HTTP/2 server，注册通用 {@link GrpcFrameService}。
 * 上层 RpcServer 通过 bind(port, onFrame) 接收 Frame；回写通过 setSendBackHook 注入
 * GrpcChannelRegistry（与自研栈 NativeResponseWriter 等价）。
 */
public class GrpcTransportServer implements TransportServer {

    private static final Logger log = LoggerFactory.getLogger(GrpcTransportServer.class);

    private final GrpcFrameAdapter adapter;
    private final GrpcChannelRegistry registry;
    private Server server;
    private int boundPort;
    private Consumer<Frame> onFrame;
    private final SslContext sslContext;

    public GrpcTransportServer() {
        this(null);
    }

    public GrpcTransportServer(SslContext sslContext) {
        this.adapter = new GrpcFrameAdapter();
        this.registry = new GrpcChannelRegistry();
        this.sslContext = sslContext;
    }

    public GrpcChannelRegistry getRegistry() {
        return registry;
    }

    private final GrpcConnections connections = new GrpcConnections("grpc");

    @Override
    public void onConnectionChange(java.util.function.BiConsumer<String, Integer> observer) {
        connections.observer = observer;
    }

    @Override
    public void setMaxConnections(int maxConnections) {
        connections.setMaxConnections(maxConnections);
    }

    @Override
    public void bind(int port, Consumer<Frame> onFrame) {
        this.onFrame = onFrame;
        try {
            GrpcFrameService frameService = new GrpcFrameService(adapter, onFrame, registry);
            // 拦截器：透传 metadata 到 InvocationContext（双栈映射），首版仅日志
            ServerInterceptor ctxInterceptor = new ServerInterceptor() {
                @Override
                public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                        ServerCall<ReqT, RespT> call, Metadata headers,
                        ServerCallHandler<ReqT, RespT> next) {
                    return next.startCall(call, headers);
                }
            };
            NettyServerBuilder builder = NettyServerBuilder.forPort(port).addTransportFilter(connections)
                    .intercept(connections)
                    .addService(ServerInterceptors.intercept(frameService, ctxInterceptor))
                    .maxInboundMessageSize(64 * 1024 * 1024);
            if (sslContext != null) {
                builder.sslContext(sslContext);
            }
            server = builder.build().start();
            this.boundPort = server.getPort();
            log.info("grpc transport server bound on {}", boundPort);
        } catch (Exception e) {
            throw new RuntimeException("grpc server bind failed on port " + port, e);
        }
    }

    @Override
    public void shutdownGracefully() {
        if (server != null) {
            try {
                server.shutdown().awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public int boundPort() {
        return boundPort;
    }

    @Override
    public boolean isActive() {
        return server != null && !server.isShutdown();
    }
}
