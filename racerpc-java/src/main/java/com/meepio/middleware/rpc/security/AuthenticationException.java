package com.meepio.middleware.rpc.security;

/** 认证失败。消息会原样写入 {@code UNAUTHORIZED} 响应，调用方可见，不应包含内部细节。 */
public class AuthenticationException extends RuntimeException {

    public AuthenticationException(String message) {
        super(message);
    }

    public AuthenticationException(String message, Throwable cause) {
        super(message, cause);
    }
}
