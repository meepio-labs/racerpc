package com.meepio.middleware.rpc.security;

/** 服务/方法级授权扩展点。认证通过后调用；返回 false 时框架回 {@code FORBIDDEN}。 */
@FunctionalInterface
public interface AccessPolicy {

    boolean isAllowed(Principal principal, AuthRequest request);

    /** 默认策略：已认证调用方可以访问任意服务/方法。 */
    AccessPolicy ALLOW_ALL = (principal, request) -> true;
}
