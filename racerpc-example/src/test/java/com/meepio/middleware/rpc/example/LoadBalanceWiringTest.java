package com.meepio.middleware.rpc.example;

import com.meepio.middleware.rpc.cluster.LoadBalance;
import com.meepio.middleware.rpc.cluster.LoadBalanceRegistry;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.spring.RpcAutoConfiguration;
import com.meepio.middleware.rpc.spring.RpcReferenced;
import org.junit.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;

/**
 * 验证 load-balance 配置真的决定了注入到代理里的负载均衡实现。
 */
public class LoadBalanceWiringTest {

    public interface Echo {
        String echo(String value);
    }

    public static class Client {
        @RpcReferenced(interfaceClass = Echo.class)
        Echo fromGlobal;

        @RpcReferenced(interfaceClass = Echo.class, loadBalance = "random")
        Echo overridden;
    }

    public static class CustomLoadBalance implements LoadBalance {
        @Override
        public InstanceInfo select(List<InstanceInfo> invokers, com.meepio.middleware.rpc.cluster.Invocation invocation) {
            return invokers == null || invokers.isEmpty() ? null : invokers.get(0);
        }

        @Override
        public String type() {
            return "custom";
        }
    }

    @Test
    public void globalConfigSelectsStrategyAndAnnotationOverridesIt() throws Exception {
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            Map<String, Object> properties = new HashMap<String, Object>();
            properties.put("rpc.provider.listeners.native", 0);
            properties.put("rpc.governance.load-balance", "consistenthash");
            ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("loadBalance", properties));
            ctx.register(RpcAutoConfiguration.class, Client.class);
            ctx.refresh();

            Client client = ctx.getBean(Client.class);
            assertEquals("consistenthash", loadBalanceOf(client.fromGlobal).type());
            assertEquals("random", loadBalanceOf(client.overridden).type());
        }
    }

    @Test
    public void defaultStrategyStaysRandom() throws Exception {
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            Map<String, Object> properties = new HashMap<String, Object>();
            properties.put("rpc.provider.listeners.native", 0);
            ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("loadBalance", properties));
            ctx.register(RpcAutoConfiguration.class, Client.class);
            ctx.refresh();

            assertEquals("random", loadBalanceOf(ctx.getBean(Client.class).fromGlobal).type());
        }
    }

    @Test
    public void leastActiveCanBeSelectedByConfig() throws Exception {
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            Map<String, Object> properties = new HashMap<String, Object>();
            properties.put("rpc.provider.listeners.native", 0);
            properties.put("rpc.governance.load-balance", "leastactive");
            ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("loadBalance", properties));
            ctx.register(RpcAutoConfiguration.class, Client.class);
            ctx.refresh();

            LoadBalanceRegistry registry = ctx.getBean(LoadBalanceRegistry.class);
            assertEquals("leastactive", registry.resolve("leastactive").type());
            assertEquals("leastactive", loadBalanceOf(ctx.getBean(Client.class).fromGlobal).type());
        }
    }

    @Test
    public void customBeanReplacesDefaultButKeepsConsistentHash() {
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            ctx.registerBean("customLoadBalance", LoadBalance.class, CustomLoadBalance::new);
            Map<String, Object> properties = new HashMap<String, Object>();
            properties.put("rpc.provider.listeners.native", 0);
            ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("loadBalance", properties));
            ctx.register(RpcAutoConfiguration.class);
            ctx.refresh();

            LoadBalanceRegistry registry = ctx.getBean(LoadBalanceRegistry.class);
            assertEquals("custom", registry.getDefault().type());
            assertEquals("consistenthash", registry.resolve("consistenthash").type());
            assertEquals("leastactive", registry.resolve("leastactive").type());
        }
    }

    private static LoadBalance loadBalanceOf(Object proxy) throws Exception {
        InvocationHandler handler = Proxy.getInvocationHandler(proxy);
        Field field = handler.getClass().getDeclaredField("loadBalance");
        field.setAccessible(true);
        return (LoadBalance) field.get(handler);
    }
}
