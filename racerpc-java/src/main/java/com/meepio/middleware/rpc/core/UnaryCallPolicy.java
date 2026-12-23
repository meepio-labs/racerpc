package com.meepio.middleware.rpc.core;

import java.lang.reflect.Method;

/** Binds a synchronous unary consumer policy once when a service proxy is created. */
@FunctionalInterface
public interface UnaryCallPolicy {
    /** Return null if the reference needs no policy. */
    Bound bind(String serviceKey, Class<?> serviceInterface);

    @FunctionalInterface
    interface Bound {
        Object invoke(Method method, Object[] arguments, Call downstream) throws Throwable;
    }

    @FunctionalInterface
    interface Call {
        Object invoke() throws Throwable;
    }
}
