package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.cluster.ClusterInvoker;
import com.meepio.middleware.rpc.cluster.InvocationOptions;
import com.meepio.middleware.rpc.cluster.LoadBalance;

import java.lang.reflect.Proxy;

/**
 * 消费端代理工厂。
 */
public class ReferFactory {

    private final RegistryDiscovery discovery;
    private final RpcClient rpcClient;

    private final UnaryCallPolicy policy;

    public ReferFactory(RegistryDiscovery discovery, RpcClient rpcClient, UnaryCallPolicy policy) {
        this.discovery = discovery;
        this.rpcClient = rpcClient;
        this.policy = policy;
    }

    public ReferFactory(RegistryDiscovery discovery, RpcClient rpcClient) {
        this(discovery, rpcClient, null);
    }

    @SuppressWarnings("unchecked")
    public <T> T create(Class<T> interfaceClass, String serviceKey, InvocationOptions options,
                        LoadBalance loadBalance, ClusterInvoker clusterInvoker) {
        ReferInvocationHandler handler = new ReferInvocationHandler(
                interfaceClass, serviceKey, options, discovery, rpcClient, loadBalance, clusterInvoker,
                policy == null ? null : policy.bind(serviceKey, interfaceClass));
        return (T) Proxy.newProxyInstance(
                interfaceClass.getClassLoader(),
                new Class<?>[]{interfaceClass},
                handler);
    }
}
