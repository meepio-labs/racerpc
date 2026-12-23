package com.meepio.middleware.rpc.transport.grpc;

import com.meepio.middleware.rpc.transport.ProviderProtocol;
import com.meepio.middleware.rpc.transport.TlsSettings;

public final class StandardGrpcProtocol implements ProviderProtocol {
    @Override
    public Listener createListener() {
        return new StandardGrpcListener();
    }

    @Override
    public Listener createListener(TlsSettings tls) {
        GrpcTls settings = GrpcTls.from(tls);
        return new StandardGrpcListener(settings.requireServerContext("grpc-standard"));
    }
}
