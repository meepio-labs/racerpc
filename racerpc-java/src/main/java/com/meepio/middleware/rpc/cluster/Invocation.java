package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.protocol.InvocationContext;

/**
 * 一次方法调用的描述。
 */
public class Invocation {

    private final String serviceKey;
    private final String methodName;
    private final Class<?>[] paramTypes;
    private final Object[] args;
    private final InvocationContext context;
    private final boolean streaming;
    private final boolean idempotent;
    private final InvocationOptions options;

    public Invocation(String serviceKey, String methodName, Class<?>[] paramTypes,
                      Object[] args, InvocationContext context, boolean streaming,
                      InvocationOptions options) {
        this(serviceKey, methodName, paramTypes, args, context, streaming, options, false);
    }

    public Invocation(String serviceKey, String methodName, Class<?>[] paramTypes, Object[] args,
                      InvocationContext context, boolean streaming, InvocationOptions options,
                      boolean idempotent) {
        this.idempotent = idempotent;
        this.serviceKey = serviceKey;
        this.methodName = methodName;
        this.paramTypes = paramTypes;
        this.args = args;
        this.context = context;
        this.streaming = streaming;
        this.options = options;
    }

    public String getServiceKey() { return serviceKey; }
    public String getMethodName() { return methodName; }
    public Class<?>[] getParamTypes() { return paramTypes; }
    public Object[] getArgs() { return args; }
    public InvocationContext getContext() { return context; }
    public boolean isIdempotent() { return idempotent; }
    public boolean isStreaming() { return streaming; }
    public InvocationOptions getOptions() { return options; }
}
