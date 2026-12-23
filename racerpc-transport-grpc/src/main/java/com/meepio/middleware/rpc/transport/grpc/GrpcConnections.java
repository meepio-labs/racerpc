package com.meepio.middleware.rpc.transport.grpc;

import io.grpc.Attributes;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerTransportFilter;
import io.grpc.Status;
import java.util.function.BiConsumer;
import java.util.concurrent.atomic.AtomicInteger;

final class GrpcConnections extends ServerTransportFilter implements ServerInterceptor {
    private static final Attributes.Key<Object> PEER = Attributes.Key.create("racerpc-peer");
    static final Context.Key<Object> CURRENT = Context.key("racerpc-peer");
    private final String protocol;
    private final AtomicInteger active = new AtomicInteger();
    private volatile int maxConnections = 10_000;
    BiConsumer<String, Integer> observer = (name, delta) -> { };

    GrpcConnections(String protocol) { this.protocol = protocol; }

    void setMaxConnections(int maxConnections) { this.maxConnections = maxConnections; }

    int activeConnections() { return active.get(); }

    @Override
    public Attributes transportReady(Attributes attributes) {
        int current = active.incrementAndGet();
        if (maxConnections > 0 && current > maxConnections) {
            active.decrementAndGet();
            throw Status.RESOURCE_EXHAUSTED
                    .withDescription(protocol + " provider reached max-connections=" + maxConnections)
                    .asRuntimeException();
        }
        observer.accept(protocol, 1);
        return attributes.toBuilder().set(PEER, new Object()).build();
    }

    @Override
    public void transportTerminated(Attributes attributes) {
        // TLS 握手失败时 transportReady 尚未执行，attributes 可能为 null 或不含 PEER，此时没有占用配额。
        if (attributes != null && attributes.get(PEER) != null) {
            active.decrementAndGet();
            observer.accept(protocol, -1);
        }
    }

    @Override
    public <Req, Resp> ServerCall.Listener<Req> interceptCall(ServerCall<Req, Resp> call,
            Metadata headers, ServerCallHandler<Req, Resp> next) {
        Object peer = call.getAttributes().get(PEER);
        if (peer == null) {
            call.close(Status.RESOURCE_EXHAUSTED
                    .withDescription(protocol + " provider reached max-connections=" + maxConnections), new Metadata());
            return new ServerCall.Listener<Req>() { };
        }
        Context context = Context.current().withValue(CURRENT, peer);
        return Contexts.interceptCall(context, call, headers, next);
    }
}
