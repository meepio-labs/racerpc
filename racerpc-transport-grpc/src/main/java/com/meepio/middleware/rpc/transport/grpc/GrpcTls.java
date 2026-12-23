package com.meepio.middleware.rpc.transport.grpc;

import com.meepio.middleware.rpc.transport.TlsSettings;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContextBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.util.InsecureTrustManagerFactory;

import javax.net.ssl.SSLException;
import java.io.File;

/**
 * gRPC 的 TLS 上下文，基于 grpc-netty-shaded 自带的 Netty。
 * <p>
 * 服务端上下文只在配置了服务端证书时构建，客户端上下文总是可以构建（未配置 CA 时使用系统信任库）。
 */
final class GrpcTls {

    private static final GrpcTls PLAINTEXT = new GrpcTls(false, null, null);

    private final boolean enabled;
    private final SslContext server;
    private final SslContext client;

    private GrpcTls(boolean enabled, SslContext server, SslContext client) {
        this.enabled = enabled;
        this.server = server;
        this.client = client;
    }

    static GrpcTls plaintext() {
        return PLAINTEXT;
    }

    static GrpcTls from(TlsSettings tls) {
        if (tls == null || !tls.isEnabled()) {
            return PLAINTEXT;
        }
        try {
            SslContext serverContext = tls.hasServerCertificate() ? serverContext(tls) : null;
            return new GrpcTls(true, serverContext, clientContext(tls));
        } catch (SSLException e) {
            throw new IllegalArgumentException("cannot initialise gRPC TLS, check rpc.transport.tls file paths", e);
        }
    }

    private static SslContext serverContext(TlsSettings tls) throws SSLException {
        SslContextBuilder builder = GrpcSslContexts.forServer(
                new File(tls.getCertChain()), new File(tls.getPrivateKey()));
        if (tls.getTrustCert() != null) {
            builder.trustManager(new File(tls.getTrustCert()));
        }
        builder.clientAuth(tls.isRequireClientAuth() ? ClientAuth.REQUIRE : ClientAuth.NONE);
        return builder.build();
    }

    private static SslContext clientContext(TlsSettings tls) throws SSLException {
        SslContextBuilder builder = GrpcSslContexts.forClient();
        if (tls.isInsecureSkipVerify()) {
            builder.trustManager(InsecureTrustManagerFactory.INSTANCE);
        } else if (tls.getTrustCert() != null) {
            builder.trustManager(new File(tls.getTrustCert()));
        }
        if (tls.hasServerCertificate()) {
            builder.keyManager(new File(tls.getCertChain()), new File(tls.getPrivateKey()));
        }
        return builder.build();
    }

    boolean isEnabled() {
        return enabled;
    }

    /** 返回服务端上下文；未配置服务端证书时返回 null。 */
    SslContext serverContext() {
        return server;
    }

    /** 返回客户端上下文；明文模式下返回 null。 */
    SslContext clientContext() {
        return client;
    }

    /** 启动 TLS 端口前校验服务端证书是否齐全。 */
    SslContext requireServerContext(String protocol) {
        if (enabled && server == null) {
            throw new IllegalStateException(protocol + " TLS is enabled but rpc.transport.tls.cert-chain/private-key are missing");
        }
        return server;
    }
}
