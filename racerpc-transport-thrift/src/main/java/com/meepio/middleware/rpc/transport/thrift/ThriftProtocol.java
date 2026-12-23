package com.meepio.middleware.rpc.transport.thrift;

import com.meepio.middleware.rpc.transport.ProviderProtocol;

public final class ThriftProtocol implements ProviderProtocol {
    @Override
    public Listener createListener() {
        return new ThriftListener();
    }
}
