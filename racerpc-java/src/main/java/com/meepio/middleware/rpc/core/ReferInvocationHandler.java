package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.cluster.ClusterInvoker;
import com.meepio.middleware.rpc.cluster.Invocation;
import com.meepio.middleware.rpc.cluster.InvocationAction;
import com.meepio.middleware.rpc.cluster.InvocationOptions;
import com.meepio.middleware.rpc.cluster.LoadBalance;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * 消费端动态代理。把接口方法调用编排为：
 * Registry.list → LoadBalance.select → ClusterInvoker.invoke → RpcClient.invoke
 */
public class ReferInvocationHandler implements InvocationHandler {

    private final Class<?> interfaceClass;
    private final String serviceKey;
    private final InvocationOptions options;
    private final RegistryDiscovery discovery;
    private final RpcClient rpcClient;
    private final LoadBalance loadBalance;
    private final ClusterInvoker clusterInvoker;

    private final UnaryCallPolicy.Bound policy;

    public ReferInvocationHandler(Class<?> interfaceClass, String serviceKey,
                                  InvocationOptions options, RegistryDiscovery discovery,
                                  RpcClient rpcClient, LoadBalance loadBalance,
                                  ClusterInvoker clusterInvoker) {
        this(interfaceClass, serviceKey, options, discovery, rpcClient, loadBalance, clusterInvoker, null);
    }

    ReferInvocationHandler(Class<?> interfaceClass, String serviceKey, InvocationOptions options,
                           RegistryDiscovery discovery, RpcClient rpcClient, LoadBalance loadBalance,
                           ClusterInvoker clusterInvoker, UnaryCallPolicy.Bound policy) {
        this.policy = policy;
        this.interfaceClass = interfaceClass;
        this.serviceKey = serviceKey;
        this.options = options;
        this.discovery = discovery;
        this.rpcClient = rpcClient;
        this.loadBalance = loadBalance;
        this.clusterInvoker = clusterInvoker;
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        // Object 原生方法直接放行
        if (method.getDeclaringClass() == Object.class) {
            return method.invoke(this, args);
        }

        InvocationContext ctx = InvocationContext.current();
        ctx.setServiceKey(serviceKey);
        ctx.setMethodName(method.getName());
        ctx.setTimeoutMillis(options.getTimeoutMillis());

        CompletableFuture<Object> call = rpcClient.beginCall(UnaryInterceptor.Stage.CLIENT_CALL, serviceKey,
                method.getName(), args, ctx);
        if (call.isDone()) {
            try { return call.get(); }
            catch (java.util.concurrent.ExecutionException e) { throw e.getCause(); }
        }
        try {
            Object value = policy == null ? invokeCluster(method, args, ctx)
                    : policy.invoke(method, args, () -> invokeCluster(method, args, ctx));
            call.complete(value);
            return value;
        } catch (Throwable error) {
            call.completeExceptionally(error);
            throw error;
        }
    }

    private Object invokeCluster(Method method, Object[] args, InvocationContext ctx) throws Throwable {
        Invocation invocation = new Invocation(serviceKey, method.getName(),
                method.getParameterTypes(), args, ctx, false, options,
                method.isAnnotationPresent(RpcIdempotent.class));

        List<InstanceInfo> invokers = discovery.listInstances(serviceKey, rpcClient.transportType());

        InvocationAction action = new InvocationAction() {
            private InvocationContext attemptContext;

            // Capture trace data after cluster decorators run and reuse it across async retries.
            private synchronized InvocationContext attemptContext() {
                if (attemptContext == null) attemptContext = InvocationContext.copy(ctx);
                return attemptContext;
            }

            @Override
            public CompletableFuture<Object> doInvoke(InstanceInfo instance, Invocation inv) {
                RpcRequest req = new RpcRequest();
                req.setServiceKey(serviceKey);
                req.setMethodName(method.getName());
                req.setParameterTypeNames(toTypeNames(method.getParameterTypes()));
                req.setArguments(args);
                req.clusterAttempt = true;
                return rpcClient.invoke(instance, req, attemptContext(), options.getTimeoutMillis());
            }
        };

        CompletableFuture<Object> future = clusterInvoker.invoke(invokers, invocation, action);
        // 同步等待（unary）。流式分支另走 StreamRefer。
        try {
            return future.get(options.getTimeoutMillis() + 1000, java.util.concurrent.TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.ExecutionException ee) {
            throw ee.getCause() != null ? ee.getCause() : ee;
        }
    }

    private static String[] toTypeNames(Class<?>[] types) {
        if (types == null || types.length == 0) {
            return new String[0];
        }
        String[] names = new String[types.length];
        for (int i = 0; i < types.length; i++) {
            names[i] = types[i].getName();
        }
        return names;
    }
}
