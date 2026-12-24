package com.meepio.middleware.rpc.transport;

/**
 * 与具体网络库无关的 TLS 配置，证书与私钥均为 PEM 文件路径。
 * <p>
 * 服务端需要证书链与私钥，客户端需要信任的 CA 证书。双向认证时服务端额外配置信任 CA 并要求客户端证书，
 * 客户端配置自己的证书与私钥。任意一项被配置即视为开启 TLS，全部为空时保持明文。
 * <p>
 * 各传输适配器把这份配置翻译成自己的 SSLContext。放在核心模块里是为了让 native、gRPC、Thrift
 * 共用一套配置语义，同时核心模块不依赖 Netty。
 */
public final class TlsSettings {

    private static final TlsSettings DISABLED = new TlsSettings(builder());

    private final String certChain;
    private final String privateKey;
    private final String trustCert;
    private final String serverName;
    private final boolean requireClientAuth;
    private final boolean insecureSkipVerify;

    private TlsSettings(Builder builder) {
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

    public static TlsSettings disabled() {
        return DISABLED;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** 任意一项配置即视为开启 TLS。 */
    public boolean isEnabled() {
        return certChain != null || trustCert != null || insecureSkipVerify;
    }

    /** 是否具备签发服务端证书的条件。 */
    public boolean hasServerCertificate() {
        return certChain != null && privateKey != null;
    }

    public String getCertChain() { return certChain; }
    public String getPrivateKey() { return privateKey; }
    public String getTrustCert() { return trustCert; }
    public String getServerName() { return serverName; }
    public boolean isRequireClientAuth() { return requireClientAuth; }
    public boolean isInsecureSkipVerify() { return insecureSkipVerify; }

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

        public TlsSettings build() {
            return new TlsSettings(this);
        }
    }
}
