package com.meepio.middleware.rpc.spring;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 标记 Consumer 引用字段，由 BeanPostProcessor 注入动态代理。
 */
@Target(ElementType.FIELD)
@Retention(RetentionPolicy.RUNTIME)
public @interface RpcReferenced {
    Class<?> interfaceClass();
    String group() default "default";
    String version() default "1.0.0";
    String transport() default "";
    long timeoutMillis() default 0;
    String cluster() default "";
    String loadBalance() default "";
    int retries() default -1;
}
