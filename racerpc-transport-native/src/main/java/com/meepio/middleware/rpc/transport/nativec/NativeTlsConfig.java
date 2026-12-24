package com.meepio.middleware.rpc.transport.nativec;

import io.netty.handler.ssl.ClientAuth;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import com.meepio.middleware.rpc.transport.TlsSettings;

import javax.net.ssl.SSLException;
import java.io.File;

/**
 * RACE native 传输的 TLS 配置，文件均为 PEM 格式。
 * <p>
 * 服务端需要证书链与私钥，客户端需要信任的 CA 证书。双向认证时服务端额外配置信任 CA 并要求客户端证书，
 * 客户端配置自己的证书与私钥。任意一项被配置即视为开启 TLS，全部为空时保持明文。
 */
public final class NativeTlsConfig {

    private final String certChain;
    private final String privateKey;
    private final String trustCert;
    private final String serverName;
    private final boolean requireClientAuth;
    private final boolean insecureSkipVerify;

    private NativeTlsConfig(Builder builder) {
        this.certChain = trimToNull(builder.certChain);
        this.privateKey = trimToNull(builder.privateKey);
        this.trustCert = trimToNull(builder.trustCert);
        this.serverName = trimToNull(builder.serverName);
        this.requireClientAuth = builder.requireClientAuth;
        this.insecureSkipVerify = builder.insecureSkipVerify;
        if ((certChain == null) != (privateKey == null)) {
            throw new IllegalArgumentException("tls cert-chain and private-key must be configured together");
        }
        if (requireClientAuth && trustCert == null) {
            throw new IllegalArgumentException("tls require-client-auth needs trust-cert to verify client certificates");
        }
        if (insecureSkipVerify && trustCert != null) {
            throw new IllegalArgumentException("tls trust-cert and insecure-skip-verify are mutually exclusive");
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    /** 把与网络库无关的 TLS 配置翻译成 Netty 上下文；未开启 TLS 时返回 null。 */
    public static NativeTlsConfig from(TlsSettings tls) {
        if (tls == null || !tls.isEnabled()) {
            return null;
        }
        return builder()
                .certChain(tls.getCertChain())
                .privateKey(tls.getPrivateKey())
                .trustCert(tls.getTrustCert())
                .serverName(tls.getServerName())
                .requireClientAuth(tls.isRequireClientAuth())
                .insecureSkipVerify(tls.isInsecureSkipVerify())
                .build();
    }

    /** 任意一项配置即视为开启 TLS。 */
    public boolean isEnabled() {
        return certChain != null || trustCert != null || insecureSkipVerify;
    }

    /** 服务端是否具备签发证书的条件。 */
    public boolean hasServerCertificate() {
        return certChain != null && privateKey != null;
    }

    public String getCertChain() { return certChain; }
    public String getPrivateKey() { return privateKey; }
    public String getTrustCert() { return trustCert; }
    public String getServerName() { return serverName; }
    public boolean isRequireClientAuth() { return requireClientAuth; }
    public boolean isInsecureSkipVerify() { return insecureSkipVerify; }

    public SslContext createServerContext() throws SSLException {
        if (!hasServerCertificate()) {
            throw new IllegalStateException("tls server needs cert-chain and private-key");
        }
        SslContextBuilder builder = SslContextBuilder.forServer(new File(certChain), new File(privateKey));
        if (trustCert != null) {
            builder.trustManager(new File(trustCert));
        }
        builder.clientAuth(requireClientAuth ? ClientAuth.REQUIRE : ClientAuth.NONE);
        return builder.build();
    }

    public SslContext createClientContext() throws SSLException {
        SslContextBuilder builder = SslContextBuilder.forClient();
        if (insecureSkipVerify) {
            builder.trustManager(InsecureTrustManagerFactory.INSTANCE);
        } else if (trustCert != null) {
            builder.trustManager(new File(trustCert));
        }
        if (!insecureSkipVerify) {
            builder.endpointIdentificationAlgorithm("HTTPS");
        }
        if (hasServerCertificate()) {
            builder.keyManager(new File(certChain), new File(privateKey));
        }
        return builder.build();
    }

    private static String trimToNull(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    public static final class Builder {
        private String certChain;
        private String privateKey;
        private String trustCert;
        private String serverName;
        private boolean requireClientAuth;
        private boolean insecureSkipVerify;

        public Builder certChain(String value) { this.certChain = value; return this; }
        public Builder privateKey(String value) { this.privateKey = value; return this; }
        public Builder trustCert(String value) { this.trustCert = value; return this; }
        public Builder serverName(String value) { this.serverName = value; return this; }
        public Builder requireClientAuth(boolean value) { this.requireClientAuth = value; return this; }
        public Builder insecureSkipVerify(boolean value) { this.insecureSkipVerify = value; return this; }

        public NativeTlsConfig build() {
            return new NativeTlsConfig(this);
        }
    }
}
