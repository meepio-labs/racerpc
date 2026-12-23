package com.meepio.middleware.rpc.transport.grpc;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/** Maps a Java service interface to a unary protobuf service in a generated file descriptor. */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
public @interface GrpcContract {
    Class<?> schema();
    /** Unqualified service name in the proto file; defaults to the Java interface name. */
    String service() default "";
}
