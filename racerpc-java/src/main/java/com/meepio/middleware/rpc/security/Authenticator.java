package com.meepio.middleware.rpc.security;

/**
 * 身份认证扩展点。实现须快速、无阻塞，并只依赖 {@link AuthRequest} 中的不可信声明与本地/缓存数据。
 * <p>
 * 认证失败抛 {@link AuthenticationException}，框架统一回 {@code UNAUTHORIZED}。
 */
@FunctionalInterface
public interface Authenticator {
    Principal authenticate(AuthRequest request);
}
