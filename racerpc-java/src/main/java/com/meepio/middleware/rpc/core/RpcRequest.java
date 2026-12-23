package com.meepio.middleware.rpc.core;

import java.io.Serializable;
import java.util.Arrays;

/**
 * RPC 请求体（序列化进 Frame.body）。
 * 跨语言场景建议改用 Protobuf message；Java 内部可直接用本类（Hessian2 序列化）。
 */
public class RpcRequest implements Serializable {

    private static final long serialVersionUID = 1L;

    // A proxy wraps all cluster attempts in one logical call. This flag stays local.
    transient boolean clusterAttempt;
    private String serviceKey;
    private String methodName;
    private String[] parameterTypeNames;
    private Object[] arguments;

    public String getServiceKey() { return serviceKey; }
    public void setServiceKey(String serviceKey) { this.serviceKey = serviceKey; }

    public String getMethodName() { return methodName; }
    public void setMethodName(String methodName) { this.methodName = methodName; }

    public String[] getParameterTypeNames() { return parameterTypeNames; }
    public void setParameterTypeNames(String[] parameterTypeNames) { this.parameterTypeNames = parameterTypeNames; }

    public Object[] getArguments() { return arguments; }
    public void setArguments(Object[] arguments) { this.arguments = arguments; }

    @Override
    public String toString() {
        return "RpcRequest{" + serviceKey + "#" + methodName
                + ", args=" + (arguments == null ? 0 : arguments.length) + "}";
    }
}
