package com.meepio.middleware.rpc.transport.grpc;

import com.meepio.middleware.rpc.protocol.Frame;
import io.grpc.BindableService;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.Consumer;

/**
 * 把 RPC 统一 Frame 模型适配到 gRPC unary/streaming call 语义。
 * <p>
 * 设计：定义一个通用 {@code rpc/frame} 方法，请求/响应都是 byte[]（即 Frame 经
 * GrpcFrameAdapter 编码后的净荷）。服务端入站 byte[] → 解码 Frame → 交给上层 onFrame 回调；
 * 上层通过 sendBackHook 回写的 Frame 由 GrpcResponseStreamObserver 编码后发回客户端。
 * <p>
 * 为什么不在 ServerCall 直接发回响应：上层 RpcServer.handleFrame 是异步的（提交到业务线程池），
 * 返回时原始 ServerCall 上下文已不在栈上。所以我们在 onFrame 时把 streamId/requestId →
 * StreamObserver 映射记下，回写时按 requestId 取回 Observer 发送。
 */
public class GrpcFrameService implements BindableService {

    private static final Logger log = LoggerFactory.getLogger(GrpcFrameService.class);

    static final String SERVICE_NAME = "rpc.FrameService";
    static final String METHOD_UNARY = "unary";
    static final String METHOD_STREAM = "stream";

    private final GrpcFrameAdapter adapter;
    private final Consumer<Frame> onFrame;
    /** requestId -> 入站 StreamObserver（用于回写响应帧） */
    private final GrpcChannelRegistry registry;

    public GrpcFrameService(GrpcFrameAdapter adapter, Consumer<Frame> onFrame, GrpcChannelRegistry registry) {
        this.adapter = adapter;
        this.onFrame = onFrame;
        this.registry = registry;
    }

    @Override
    public ServerServiceDefinition bindService() {
        MethodDescriptor.Marshaller<byte[]> marshaller = new ByteArrayMarshaller();
        MethodDescriptor<byte[], byte[]> unaryDesc = MethodDescriptor.<byte[], byte[]>newBuilder()
                .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE_NAME, METHOD_UNARY))
                .setType(MethodDescriptor.MethodType.UNARY)
                .setRequestMarshaller(marshaller)
                .setResponseMarshaller(marshaller)
                .build();
        MethodDescriptor<byte[], byte[]> streamDesc = MethodDescriptor.<byte[], byte[]>newBuilder()
                .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE_NAME, METHOD_STREAM))
                .setType(MethodDescriptor.MethodType.SERVER_STREAMING)
                .setRequestMarshaller(marshaller)
                .setResponseMarshaller(marshaller)
                .build();

        return ServerServiceDefinition.builder(SERVICE_NAME)
                .addMethod(unaryDesc, new FrameServerCallHandler(false))
                .addMethod(streamDesc, new FrameServerCallHandler(true))
                .build();
    }

    /** 处理入站请求帧，触发上层 onFrame；同时把 call 注册到 registry 供回写 */
    private class FrameServerCallHandler implements ServerCallHandler<byte[], byte[]> {
        private final boolean streaming;
        FrameServerCallHandler(boolean streaming) { this.streaming = streaming; }

        @Override
        public ServerCall.Listener<byte[]> startCall(final ServerCall<byte[], byte[]> call, final Metadata headers) {
            // 必须主动 request inbound messages，否则 gRPC 不会回调 onMessage
            call.request(2);
            return new ServerCall.Listener<byte[]>() {
                private long requestId = -1L;
                private int streamId = 0;
                private GrpcResponseWriter writer;

                @Override
                public void onMessage(byte[] payload) {
                    Frame frame = adapter.decode(payload);
                    this.requestId = frame.getRequestId();
                    this.streamId = frame.getStreamId();
                    this.writer = new GrpcResponseWriter(adapter, call, streaming, requestId, registry);
                    // 注册回写通道，供 NativeResponseWriter 等价路径回写
                    GrpcResponseWriter reply = writer;
                    frame.setReplyWriter(response -> GrpcChannelRegistry.write(reply, response));
                    registry.register(requestId, writer);
                    log.debug("grpc onMessage: type={}, reqId={}, streamId={}, payloadLen={}",
                            frame.getFrameType(), requestId, streamId, payload.length);
                    // 交给上层（RpcServer.handleFrame）处理
                    if (onFrame != null) {
                        onFrame.accept(frame.setInboundConnection(GrpcConnections.CURRENT.get()).setInboundProtocol("grpc"));
                    }
                }

                @Override
                public void onHalfClose() {
                    // unary：onMessage 已处理；streaming：onMessage 已处理
                }

                @Override
                public void onCancel() {
                    if (writer != null) writer.cancel();
                }

                @Override
                public void onComplete() {
                    // 客户端请求流结束，无需特殊处理
                }

                @Override
                public void onReady() {}
            };
        }
    }

    /** byte[] marshaller：gRPC Marshaller.stream 返回 InputStream，parse 读全部字节 */
    static class ByteArrayMarshaller implements MethodDescriptor.Marshaller<byte[]> {
        @Override
        public java.io.InputStream stream(byte[] value) {
            return new java.io.ByteArrayInputStream(value == null ? new byte[0] : value);
        }
        @Override
        public byte[] parse(java.io.InputStream stream) {
            try {
                java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
                byte[] buf = new byte[4096];
                int n;
                while ((n = stream.read(buf)) > 0) { out.write(buf, 0, n); }
                return out.toByteArray();
            } catch (java.io.IOException e) {
                throw new RuntimeException("parse payload failed", e);
            }
        }
    }

    /** 写出响应帧到 gRPC ServerCall */
    static class GrpcResponseWriter {
        private final GrpcFrameAdapter adapter;
        private final ServerCall<byte[], byte[]> call;
        private final boolean streaming;
        private final long requestId;
        private final GrpcChannelRegistry registry;
        private volatile boolean closed = false;
        private volatile boolean headersSent = false;

        GrpcResponseWriter(GrpcFrameAdapter adapter, ServerCall<byte[], byte[]> call,
                           boolean streaming, long requestId, GrpcChannelRegistry registry) {
            this.adapter = adapter;
            this.call = call;
            this.streaming = streaming;
            this.requestId = requestId;
            this.registry = registry;
        }

        public void write(Frame frame) {
            if (closed) return;
            synchronized (this) {
                if (closed) return;
                if (!headersSent) {
                    call.sendHeaders(new Metadata());
                    headersSent = true;
                }
                byte[] payload = adapter.encode(frame);
                call.sendMessage(payload);
            }
        }

        public void closeOk() {
            if (closed) return;
            closed = true;
            if (!headersSent) {
                call.sendHeaders(new Metadata());
                headersSent = true;
            }
            call.close(Status.OK, new Metadata());
            registry.remove(requestId, this);
        }

        public void closeError(Throwable t) {
            if (closed) return;
            closed = true;
            Status s = Status.INTERNAL.withDescription(t.getMessage() == null ? t.getClass().getSimpleName() : t.getMessage());
            Metadata m = new Metadata();
            m.put(Metadata.Key.of("x-rpc-error", Metadata.ASCII_STRING_MARSHALLER), t.getClass().getSimpleName());
            call.close(s, m);
            registry.remove(requestId, this);
        }

        public void cancel() {
            closed = true;
            registry.remove(requestId, this);
        }

        public boolean isStreaming() { return streaming; }
    }
}
