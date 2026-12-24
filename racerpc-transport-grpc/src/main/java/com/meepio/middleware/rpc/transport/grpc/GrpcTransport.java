package com.meepio.middleware.rpc.transport.grpc;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.transport.Transport;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientInterceptors;
import io.grpc.ForwardingClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NegotiationType;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * gRPC 传输栈客户端 Transport。
 * <p>
 * 维护一个到 InstanceInfo 的 ManagedChannel（HTTP/2），unary/stream 请求都用
 * {@code rpc.FrameService.unary|stream} 通用方法发送 Frame 净荷。
 * 入站响应按 requestId 路由到上层 RpcClient 注册的 onFrame 回调。
 * <p>
 * 与自研 NativeTransport 对齐：onFrame 注册一次回调，回调内按 requestId 路由 pending。
 */
public class GrpcTransport implements Transport {

    private static final Logger log = LoggerFactory.getLogger(GrpcTransport.class);

    private final InstanceInfo instance;
    private final GrpcFrameAdapter adapter;
    private final ManagedChannel channel;
    private final ConcurrentMap<String, Consumer<Frame>> frameCallbacks =
            new ConcurrentHashMap<String, Consumer<Frame>>();
    private final AtomicInteger streamSeq = new AtomicInteger(1);

    private static final MethodDescriptor.Marshaller<byte[]> MARSHALLER =
            new GrpcFrameService.ByteArrayMarshaller();

    public GrpcTransport(InstanceInfo instance) {
        this(instance, null);
    }

    public GrpcTransport(InstanceInfo instance, SslContext sslContext) {
        this.instance = instance;
        this.adapter = new GrpcFrameAdapter();
        NettyChannelBuilder builder = NettyChannelBuilder.forAddress(instance.getHost(), instance.getPort())
                .maxInboundMessageSize(64 * 1024 * 1024);
        if (sslContext != null) {
            builder.negotiationType(NegotiationType.TLS).sslContext(sslContext);
        } else {
            builder.negotiationType(NegotiationType.PLAINTEXT).usePlaintext();
        }
        this.channel = builder.build();
    }

    public ManagedChannel getChannel() {
        return channel;
    }

    @Override
    public void send(Frame frame) {
        if (channel.isShutdown() || channel.isTerminated()) {
            throw new IllegalStateException("grpc channel not active for " + instance.address());
        }
        FrameType t = frame.getFrameType();
        if (t == FrameType.REQUEST) {
            sendUnary(frame);
        } else if (t == FrameType.STREAM_OPEN) {
            sendStreamOpen(frame);
        } else {
            throw new IllegalArgumentException("unsupported frame type for client send: " + t);
        }
    }

    private MethodDescriptor<byte[], byte[]> unaryMethod() {
        return MethodDescriptor.<byte[], byte[]>newBuilder()
                .setFullMethodName(MethodDescriptor.generateFullMethodName(
                        GrpcFrameService.SERVICE_NAME, GrpcFrameService.METHOD_UNARY))
                .setType(MethodDescriptor.MethodType.UNARY)
                .setRequestMarshaller(MARSHALLER)
                .setResponseMarshaller(MARSHALLER)
                .build();
    }

    private MethodDescriptor<byte[], byte[]> streamMethod() {
        return MethodDescriptor.<byte[], byte[]>newBuilder()
                .setFullMethodName(MethodDescriptor.generateFullMethodName(
                        GrpcFrameService.SERVICE_NAME, GrpcFrameService.METHOD_STREAM))
                .setType(MethodDescriptor.MethodType.SERVER_STREAMING)
                .setRequestMarshaller(MARSHALLER)
                .setResponseMarshaller(MARSHALLER)
                .build();
    }

    private void sendUnary(Frame frame) {
        CallOptions options = CallOptions.DEFAULT;
        String timeout = frame.getAttachment("timeoutMillis");
        if (timeout != null) {
            long millis = Long.parseLong(timeout);
            if (millis > 0) options = options.withDeadlineAfter(millis, TimeUnit.MILLISECONDS);
        }
        ClientCall<byte[], byte[]> call = channel.newCall(unaryMethod(), options);
        ClientCall.Listener<byte[]> listener = new ClientCall.Listener<byte[]>() {
            @Override
            public void onMessage(byte[] payload) {
                Frame resp = adapter.decode(payload);
                dispatch(resp);
            }

            @Override
            public void onClose(Status status, Metadata trailers) {
                if (!status.isOk()) {
                    // 构造一个 RST 帧通知上层错误
                    Frame err = new Frame()
                            .setFrameType(FrameType.RESPONSE)
                            .setRequestId(frame.getRequestId())
                            .setStreamId(frame.getStreamId());
                    String code;
                    switch (status.getCode()) {
                        case RESOURCE_EXHAUSTED: code = "LIMIT"; break;
                        case DEADLINE_EXCEEDED: code = "TIMEOUT"; break;
                        case INVALID_ARGUMENT: code = "BAD_REQUEST"; break;
                        case UNAUTHENTICATED: code = "UNAUTHORIZED"; break;
                        case PERMISSION_DENIED: code = "FORBIDDEN"; break;
                        default: code = "NETWORK";
                    }
                    err.addAttachment("errorCode", code);
                    err.addAttachment("error", status.getCode().name() + ":" + status.getDescription());
                    err.setBody(new byte[0]);
                    dispatch(err);
                }
            }
        };
        byte[] payload = adapter.encode(frame);
        call.start(listener, new Metadata());
        call.request(2);
        call.sendMessage(payload);
        call.halfClose();
    }

    private void sendStreamOpen(Frame frame) {
        ClientCall<byte[], byte[]> call = channel.newCall(streamMethod(), CallOptions.DEFAULT);
        ClientCall.Listener<byte[]> listener = new ClientCall.Listener<byte[]>() {
            @Override
            public void onMessage(byte[] payload) {
                Frame resp = adapter.decode(payload);
                dispatch(resp);
            }

            @Override
            public void onClose(Status status, Metadata trailers) {
                if (!status.isOk() && status.getCode() != Status.Code.OK) {
                    Frame rst = new Frame()
                            .setFrameType(FrameType.STREAM_RST)
                            .setRequestId(frame.getRequestId())
                            .setStreamId(frame.getStreamId());
                    rst.addAttachment("error", status.getCode().name() + ":" + status.getDescription());
                    dispatch(rst);
                }
            }
        };
        byte[] payload = adapter.encode(frame);
        call.start(listener, new Metadata());
        call.request(Integer.MAX_VALUE);
        call.sendMessage(payload);
        call.halfClose();
    }

    private void dispatch(Frame resp) {
        for (Consumer<Frame> cb : frameCallbacks.values()) {
            cb.accept(resp);
        }
    }

    @Override
    public void onFrame(Consumer<Frame> callback) {
        frameCallbacks.put("cb-" + callback.hashCode(), callback);
    }

    @Override
    public int openStream(InvocationContext ctx) {
        return streamSeq.getAndIncrement();
    }

    @Override
    public void closeStream(int streamId, boolean abnormal) {
        // 服务端 streaming 由 call.onClose 自然结束，无需显式关闭
    }

    @Override
    public boolean isActive() {
        return !channel.isShutdown() && !channel.isTerminated();
    }

    @Override
    public void close() {
        try {
            channel.shutdown().awaitTermination(3, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
