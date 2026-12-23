package com.meepio.middleware.rpc.transport.thrift;

import com.meepio.middleware.rpc.transport.TlsSettings;
import io.netty.handler.ssl.ClientAuth;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;

import javax.net.ssl.SSLException;
import java.io.File;

/**
 * Thrift 监听器的 TLS 上下文。Thrift 协议本身不关心加密，Netty 在流水线最前面插入 SslHandler，
 * 之后的 TFramedTransport 帧仍然按明文布局解析。
 */
final class ThriftTls {

    private ThriftTls() {
    }

    /** 未开启 TLS 时返回 null，由监听器保持明文。 */
    static SslContext serverContext(TlsSettings tls) {
        if (tls == null || !tls.isEnabled()) {
            return null;
        }
        if (!tls.hasServerCertificate()) {
            throw new IllegalStateException("Thrift TLS is enabled but rpc.transport.tls.cert-chain/private-key are missing");
        }
        try {
            SslContextBuilder builder = SslContextBuilder.forServer(
                    new File(tls.getCertChain()), new File(tls.getPrivateKey()));
            if (tls.getTrustCert() != null) {
                builder.trustManager(new File(tls.getTrustCert()));
            }
            builder.clientAuth(tls.isRequireClientAuth() ? ClientAuth.REQUIRE : ClientAuth.NONE);
            return builder.build();
        } catch (SSLException e) {
            throw new IllegalArgumentException("cannot initialise Thrift TLS, check rpc.transport.tls file paths", e);
        }
    }
}
