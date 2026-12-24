package com.meepio.middleware.rpc.transport.grpc;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.protocol.*;
import com.meepio.middleware.rpc.protocol.wire.RpcWireProto.RpcRequestWire;
import com.meepio.middleware.rpc.protocol.wire.RpcWireProto.RpcResponseWire;
import com.meepio.middleware.rpc.serialize.wire.TypeRegistry;
import com.meepio.middleware.rpc.transport.ProviderProtocol;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import io.grpc.util.MutableHandlerRegistry;
import java.io.IOException;
import java.lang.reflect.Method;
import java.util.Collections;
import java.util.Map;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Standard gRPC on the wire. Only the in-process dispatch uses a RaceRPC envelope. */
final class StandardGrpcListener implements ProviderProtocol.Listener {
    private static final Logger LOG = Logger.getLogger(StandardGrpcListener.class.getName());
    private final MutableHandlerRegistry handlers = new MutableHandlerRegistry();
    private final Set<String> names = new HashSet<>();
    private final AtomicLong ids = new AtomicLong();
    private volatile Consumer<Frame> processor;
    private final SslContext sslContext;
    private Server server;

    StandardGrpcListener() {
        this(null);
    }

    StandardGrpcListener(SslContext sslContext) {
        this.sslContext = sslContext;
    }

    @Override
    public synchronized boolean export(String key, Class<?> api, Object implementation) {
        return export(key, api, implementation, Collections.emptyMap());
    }

    @Override
    public synchronized boolean export(String key, Class<?> api, Object implementation, Map<String, String> options) {
        try {
            Class<?> schema;
            String name;
            if (options.isEmpty()) {
                GrpcContract contract = api.getAnnotation(GrpcContract.class);
                if (contract == null) return false;
                schema = contract.schema();
                name = contract.service().isEmpty() ? api.getSimpleName() : contract.service();
            } else {
                for (String option : options.keySet()) {
                    if (!option.equals("schema") && !option.equals("service")) {
                        throw new IllegalArgumentException("Unknown grpc-standard contract option " + option + " for " + key);
                    }
                }
                String className = options.get("schema");
                if (className == null || className.trim().isEmpty()) {
                    throw new IllegalArgumentException("Missing grpc-standard contract schema for " + key);
                }
                schema = Class.forName(className, false, api.getClassLoader());
                name = options.getOrDefault("service", api.getSimpleName());
            }
            Descriptors.FileDescriptor file = (Descriptors.FileDescriptor) schema.getMethod("getDescriptor").invoke(null);
            Descriptors.ServiceDescriptor service = file.findServiceByName(name);
            if (service == null) throw new IllegalArgumentException("No protobuf service " + name + " in " + file.getName());
            if (names.contains(service.getFullName())) throw new IllegalArgumentException("Duplicate gRPC service " + service.getFullName());
            ServerServiceDefinition.Builder builder = ServerServiceDefinition.builder(service.getFullName());
            for (Descriptors.MethodDescriptor rpc : service.getMethods()) {
                if (rpc.isClientStreaming() || rpc.isServerStreaming()) {
                    throw new IllegalArgumentException("Streaming contract is not supported: " + rpc.getFullName());
                }
                String javaName = Character.toLowerCase(rpc.getName().charAt(0)) + rpc.getName().substring(1);
                Method method = findMethod(api, javaName);
                Message input = registerType(method.getParameterTypes()[0], rpc.getInputType());
                registerType(method.getReturnType(), rpc.getOutputType());
                MethodDescriptor<Message, byte[]> descriptor = MethodDescriptor.<Message, byte[]>newBuilder()
                        .setType(MethodDescriptor.MethodType.UNARY)
                        .setFullMethodName(MethodDescriptor.generateFullMethodName(service.getFullName(), rpc.getName()))
                        .setRequestMarshaller(ProtoUtils.marshaller(input))
                        .setResponseMarshaller(new GrpcFrameService.ByteArrayMarshaller()).build();
                builder.addMethod(descriptor, ServerCalls.asyncUnaryCall((request, observer) ->
                        dispatch(key, javaName, rpc, request, observer)));
            }
            handlers.addService(builder.build());
            names.add(service.getFullName());
            return true;
        } catch (ReflectiveOperationException e) {
            throw new IllegalArgumentException("Invalid protobuf contract for " + api.getName(), e);
        }
    }

    private static Method findMethod(Class<?> api, String name) {
        Method match = null;
        for (Method method : api.getMethods()) {
            if (!method.getName().equals(name)) continue;
            if (match != null || method.getParameterCount() != 1) {
                throw new IllegalArgumentException("Expected one unary Java method for " + api.getName() + "." + name);
            }
            match = method;
        }
        if (match == null) throw new IllegalArgumentException("Missing Java method " + api.getName() + "." + name);
        return match;
    }

    private static Message registerType(Class<?> type, Descriptors.Descriptor expected) throws ReflectiveOperationException {
        if (!Message.class.isAssignableFrom(type)) throw new IllegalArgumentException("Expected protobuf message " + expected.getFullName());
        Message proto = (Message) type.getMethod("getDefaultInstance").invoke(null);
        if (!proto.getDescriptorForType().equals(expected)) {
            throw new IllegalArgumentException(type.getName() + " does not match " + expected.getFullName());
        }
        TypeRegistry.register(expected.getFullName(), type);
        return proto;
    }

    private void dispatch(String key, String method, Descriptors.MethodDescriptor rpc, Message request,
                          StreamObserver<byte[]> observer) {
        RpcRequestWire envelope = RpcRequestWire.newBuilder().setServiceKey(key).setMethodName(method)
                .addParameterTypeNames(rpc.getInputType().getFullName()).addArguments(request.toByteString()).build();
        Frame frame = new Frame().setFrameType(FrameType.REQUEST).setRequestId(ids.incrementAndGet())
                .setSerializeType(SerializeType.PROTOBUF).setBody(envelope.toByteArray())
                .addAttachment(ProtocolConstants.ATTACH_SERVICE_KEY, key)
                .addAttachment(ProtocolConstants.ATTACH_METHOD_NAME, method);
        frame.setReplyWriter(reply -> respond(reply, rpc.getOutputType().getFullName(), observer));
        try {
            processor.accept(frame.setInboundConnection(GrpcConnections.CURRENT.get()).setInboundProtocol("grpc-standard"));
        } catch (RuntimeException failure) {
            // 处理链路未回写就抛异常时，gRPC 默认只返回无描述的 INTERNAL，调用方无法定位。
            LOG.log(Level.WARNING, "grpc-standard dispatch failed for " + key + "#" + method, failure);
            try {
                observer.onError(Status.INTERNAL
                        .withDescription("RPC dispatch failed: " + failure.getClass().getSimpleName())
                        .withCause(failure).asRuntimeException());
            } catch (RuntimeException alreadyClosed) {
                // 处理链路已经回写过响应，调用已关闭，无需再次通知。
            }
        }
    }

    private static void respond(Frame frame, String outputType, StreamObserver<byte[]> observer) {
        try {
            RpcResponseWire response = RpcResponseWire.parseFrom(frame.getBody());
            if (response.getHasError()) {
                observer.onError(status(response.getErrorCode()).withDescription(response.getErrorMessage()).asRuntimeException());
            } else if (!outputType.equals(response.getValueTypeName())) {
                observer.onError(Status.INTERNAL.withDescription("Unexpected response type").asRuntimeException());
            } else {
                observer.onNext(response.getValue().toByteArray());
                observer.onCompleted();
            }
        } catch (IOException e) {
            observer.onError(Status.INTERNAL.withDescription("Invalid RPC response").withCause(e).asRuntimeException());
        }
    }

    private static Status status(String code) {
        switch (RpcErrorCode.fromWire(code)) {
            case LIMIT: return Status.RESOURCE_EXHAUSTED;
            case TIMEOUT: return Status.DEADLINE_EXCEEDED;
            case NETWORK: return Status.UNAVAILABLE;
            case BAD_REQUEST: return Status.INVALID_ARGUMENT;
            case SERIALIZE: return Status.FAILED_PRECONDITION;
            case UNAUTHORIZED: return Status.UNAUTHENTICATED;
            case FORBIDDEN: return Status.PERMISSION_DENIED;
            default: return Status.INTERNAL;
        }
    }

    private final GrpcConnections connections = new GrpcConnections("grpc-standard");

    @Override
    public void onConnectionChange(java.util.function.BiConsumer<String, Integer> observer) {
        connections.observer = observer;
    }

    @Override
    public void setMaxConnections(int maxConnections) {
        connections.setMaxConnections(maxConnections);
    }

    @Override
    public void bind(int port, Consumer<Frame> processor) {
        this.processor = processor;
        try {
            NettyServerBuilder builder = NettyServerBuilder.forPort(port).addTransportFilter(connections)
                    .intercept(connections).fallbackHandlerRegistry(handlers)
                    .maxInboundMessageSize(ProtocolConstants.MAX_BODY_LENGTH);
            if (sslContext != null) {
                builder.sslContext(sslContext);
            }
            server = builder.build().start();
        } catch (IOException e) {
            throw new IllegalStateException("Cannot bind standard gRPC on port " + port, e);
        }
    }

    @Override
    public void shutdownGracefully() {
        if (server == null) return;
        try {
            if (!server.shutdown().awaitTermination(5, TimeUnit.SECONDS)) server.shutdownNow();
        } catch (InterruptedException e) {
            server.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public int boundPort() { return server == null ? 0 : server.getPort(); }

    @Override
    public boolean isActive() { return server != null && !server.isShutdown(); }
}
