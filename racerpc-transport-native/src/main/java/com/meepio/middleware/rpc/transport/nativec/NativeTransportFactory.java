package com.meepio.middleware.rpc.transport.nativec;

import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.transport.Transport;
import com.meepio.middleware.rpc.transport.TransportFactory;
import com.meepio.middleware.rpc.transport.TransportServer;
import com.meepio.middleware.rpc.transport.TlsSettings;
import io.netty.handler.ssl.SslContext;

import javax.net.ssl.SSLException;

/**
 * 自研协议栈 Transport 工厂。
 */
public class NativeTransportFactory implements TransportFactory {

    public static final long DEFAULT_HEARTBEAT_INTERVAL_MILLIS = 30_000;
    public static final long DEFAULT_HEARTBEAT_TIMEOUT_MILLIS = 5000;
    private final long intervalMillis;
    private final long timeoutMillis;
    private final boolean tlsEnabled;
    private final SslContext serverSsl;
    private final SslContext clientSsl;
    private final String serverName;
    private final boolean verifyPeer;

    public NativeTransportFactory() {
        this(DEFAULT_HEARTBEAT_INTERVAL_MILLIS, DEFAULT_HEARTBEAT_TIMEOUT_MILLIS, (NativeTlsConfig) null);
    }

    public NativeTransportFactory(long intervalMillis, long timeoutMillis) {
        this(intervalMillis, timeoutMillis, (NativeTlsConfig) null);
    }

    public NativeTransportFactory(long intervalMillis, long timeoutMillis, TlsSettings tls) {
        this(intervalMillis, timeoutMillis, NativeTlsConfig.from(tls));
    }

    public NativeTransportFactory(long intervalMillis, long timeoutMillis, NativeTlsConfig tls) {
        if (intervalMillis < 0 || timeoutMillis <= 0) {
            throw new IllegalArgumentException("heartbeat requires interval >= 0 and timeout > 0");
        }
        this.intervalMillis = intervalMillis;
        this.timeoutMillis = timeoutMillis;
        this.tlsEnabled = tls != null && tls.isEnabled();
        if (!tlsEnabled) {
            this.serverSsl = null;
            this.clientSsl = null;
            this.serverName = null;
            this.verifyPeer = false;
            return;
        }
        try {
            this.serverSsl = tls.hasServerCertificate() ? tls.createServerContext() : null;
            this.clientSsl = tls.createClientContext();
            this.serverName = tls.getServerName();
            this.verifyPeer = !tls.isInsecureSkipVerify();
        } catch (SSLException e) {
            throw new IllegalArgumentException("cannot initialise RACE TLS, check rpc.transport.tls file paths", e);
        }
    }

    public boolean hasServerTls() { return serverSsl != null; }
    public boolean hasClientTls() { return clientSsl != null; }

    @Override
    public Transport createClient(InstanceInfo instance) {
        NativeTransport transport = new NativeTransport(
                instance, intervalMillis, timeoutMillis, clientSsl, serverName, verifyPeer);
        try {
            transport.connect();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("connect interrupted", e);
        }
        return transport;
    }

    @Override
    public TransportServer createServer(int port) {
        if (tlsEnabled && serverSsl == null) {
            throw new IllegalStateException("RACE TLS is enabled but rpc.transport.tls.cert-chain/private-key are missing");
        }
        return new NativeTransportServer(serverSsl);
    }

    @Override
    public TransportFactory withTls(TlsSettings tls) {
        if (tls == null || !tls.isEnabled()) {
            return this;
        }
        return new NativeTransportFactory(intervalMillis, timeoutMillis, NativeTlsConfig.from(tls));
    }

    @Override
    public String type() {
        return "native";
    }
}
