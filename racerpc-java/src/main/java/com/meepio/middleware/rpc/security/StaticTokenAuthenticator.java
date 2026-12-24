package com.meepio.middleware.rpc.security;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 本地令牌认证：token -> principal 名称。适合接入初期或测试；生产可替换为 JWT/OAuth 校验实现。
 * <p>
 * 比较使用 {@link MessageDigest#isEqual(byte[], byte[])}，避免逐字符短路带来的时序差异。
 */
public final class StaticTokenAuthenticator implements Authenticator {

    private final Map<String, String> principalsByToken;

    public StaticTokenAuthenticator(Map<String, String> principalsByToken) {
        if (principalsByToken == null || principalsByToken.isEmpty()) {
            throw new IllegalArgumentException("at least one token is required");
        }
        Map<String, String> copy = new LinkedHashMap<String, String>(principalsByToken);
        for (Map.Entry<String, String> entry : copy.entrySet()) {
            if (entry.getKey() == null || entry.getKey().isEmpty()) {
                throw new IllegalArgumentException("token must not be empty");
            }
            if (entry.getValue() == null || entry.getValue().trim().isEmpty()) {
                throw new IllegalArgumentException("principal must not be empty for a token");
            }
        }
        this.principalsByToken = Collections.unmodifiableMap(copy);
    }

    @Override
    public Principal authenticate(AuthRequest request) {
        String token = request.getToken();
        if (token == null || token.isEmpty()) {
            throw new AuthenticationException("missing authToken");
        }
        byte[] presented = token.getBytes(StandardCharsets.UTF_8);
        for (Map.Entry<String, String> entry : principalsByToken.entrySet()) {
            if (MessageDigest.isEqual(presented, entry.getKey().getBytes(StandardCharsets.UTF_8))) {
                return new Principal(entry.getValue());
            }
        }
        throw new AuthenticationException("invalid authToken");
    }
}
