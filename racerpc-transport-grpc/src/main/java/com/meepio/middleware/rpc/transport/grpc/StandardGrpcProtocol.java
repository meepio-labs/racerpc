package com.meepio.middleware.rpc.transport.grpc;

import com.meepio.middleware.rpc.transport.ProviderProtocol;

public final class StandardGrpcProtocol implements ProviderProtocol {
    @Override
    public Listener createListener() {
        return new StandardGrpcListener();
    }
}
