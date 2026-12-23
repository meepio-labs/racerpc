package com.meepio.middleware.rpc.transport.grpc;

import io.grpc.Attributes;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerTransportFilter;
import java.util.function.BiConsumer;

final class GrpcConnections extends ServerTransportFilter implements ServerInterceptor {
    private static final Attributes.Key<Object> PEER = Attributes.Key.create("racerpc-peer");
    static final Context.Key<Object> CURRENT = Context.key("racerpc-peer");
    private final String protocol;
    BiConsumer<String, Integer> observer = (name, delta) -> { };

    GrpcConnections(String protocol) { this.protocol = protocol; }

    @Override
    public Attributes transportReady(Attributes attributes) {
        observer.accept(protocol, 1);
        return attributes.toBuilder().set(PEER, new Object()).build();
    }

    @Override
    public void transportTerminated(Attributes attributes) {
        if (attributes.get(PEER) != null) observer.accept(protocol, -1);
    }

    @Override
    public <Req, Resp> ServerCall.Listener<Req> interceptCall(ServerCall<Req, Resp> call,
            Metadata headers, ServerCallHandler<Req, Resp> next) {
        Context context = Context.current().withValue(CURRENT, call.getAttributes().get(PEER));
        return Contexts.interceptCall(context, call, headers, next);
    }
}
