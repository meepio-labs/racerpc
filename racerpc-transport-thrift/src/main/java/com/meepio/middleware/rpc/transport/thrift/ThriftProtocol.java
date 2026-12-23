package com.meepio.middleware.rpc.transport.thrift;

import com.meepio.middleware.rpc.transport.ProviderProtocol;
import com.meepio.middleware.rpc.transport.TlsSettings;

public final class ThriftProtocol implements ProviderProtocol {
    @Override
    public Listener createListener() {
        return new ThriftListener();
    }

    @Override
    public Listener createListener(TlsSettings tls) {
        return new ThriftListener(ThriftTls.serverContext(tls));
    }
}
