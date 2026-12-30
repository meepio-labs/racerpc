package com.meepio.middleware.rpc.transport.grpc;

import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.transport.Transport;
import com.meepio.middleware.rpc.transport.TransportFactory;
import com.meepio.middleware.rpc.transport.TransportServer;
import com.meepio.middleware.rpc.transport.TlsSettings;

import java.util.concurrent.CompletableFuture;

/**
 * gRPC 传输栈工厂。type = "grpc"。
 */
public class GrpcTransportFactory implements TransportFactory {

    private final GrpcTls tls;

    public GrpcTransportFactory() {
        this(GrpcTls.plaintext());
    }

    private GrpcTransportFactory(GrpcTls tls) {
        this.tls = tls;
    }

    @Override
    public Transport createClient(InstanceInfo instance) {
        return new GrpcTransport(instance, tls.clientContext());
    }

    @Override
    public CompletableFuture<Transport> createClientAsync(InstanceInfo instance) {
        return CompletableFuture.completedFuture(new GrpcTransport(instance, tls.clientContext()));
    }

    @Override
    public TransportServer createServer(int port) {
        return new GrpcTransportServer(tls.requireServerContext("gRPC"));
    }

    @Override
    public TransportFactory withTls(TlsSettings settings) {
        if (settings == null || !settings.isEnabled()) {
            return this;
        }
        return new GrpcTransportFactory(GrpcTls.from(settings));
    }

    @Override
    public String type() {
        return "grpc";
    }
}
