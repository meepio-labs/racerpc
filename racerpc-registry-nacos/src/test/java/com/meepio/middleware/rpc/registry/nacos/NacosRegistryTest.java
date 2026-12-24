package com.meepio.middleware.rpc.registry.nacos;

import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.listener.EventListener;
import com.alibaba.nacos.api.naming.listener.NamingEvent;
import com.alibaba.nacos.api.naming.pojo.Instance;
import com.meepio.middleware.rpc.protocol.ConsistencyLevel;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.NotifyListener;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.registry.RegistryConfig;
import com.meepio.middleware.rpc.registry.SubscribeOptions;
import org.junit.Test;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class NacosRegistryTest {

    private static final String SERVICE_KEY = "com.meepio.demo.Echo:1.0.0";

    @Test
    public void resolvesGroupAndClusterFromExtra() {
        RegistryConfig defaults = new RegistryConfig();
        assertEquals("DEFAULT_GROUP", NacosRegistry.resolveGroup(defaults));
        assertEquals("DEFAULT", NacosRegistry.resolveCluster(defaults));

        Map<String, String> extra = new HashMap<String, String>();
        extra.put("group", " racerpc-it ");
        extra.put("cluster", "gray");
        RegistryConfig configured = new RegistryConfig().setExtra(extra);
        assertEquals("racerpc-it", NacosRegistry.resolveGroup(configured));
        assertEquals("gray", NacosRegistry.resolveCluster(configured));

        Map<String, String> aliases = new HashMap<String, String>();
        aliases.put("groupName", "alias-group");
        aliases.put("clusterName", "alias-cluster");
        RegistryConfig aliasConfig = new RegistryConfig().setExtra(aliases);
        assertEquals("alias-group", NacosRegistry.resolveGroup(aliasConfig));
        assertEquals("alias-cluster", NacosRegistry.resolveCluster(aliasConfig));
    }

    @Test
    public void registerDiscoverAndSubscribeUseGroupAndCluster() throws Exception {
        Recorder recorder = new Recorder();
        NacosRegistry registry = new NacosRegistry(recorder.namingService(), "racerpc-it", "gray");
        InstanceInfo instance = new InstanceInfo()
                .setServiceKey(SERVICE_KEY)
                .setHost("10.0.0.8")
                .setPort(18888)
                .setWeight(1.5)
                .setTransportType("native")
                .setMetadata(Collections.singletonMap("zone", "az1"));

        registry.register(instance, RegisterOptions.defaultInstance());
        registry.list(SERVICE_KEY);
        NotifyListener listener = new NotifyListener() {
            @Override
            public void notify(String serviceKey, List<InstanceInfo> instances) {
            }
        };
        registry.subscribe(SERVICE_KEY, new SubscribeOptions(), listener);
        registry.unsubscribe(SERVICE_KEY);

        Invocation register = recorder.first("registerInstance");
        assertNotNull(register);
        assertEquals(SERVICE_KEY, register.args[0]);
        assertEquals("racerpc-it", register.args[1]);
        Instance registered = (Instance) register.args[2];
        assertEquals("gray", registered.getClusterName());
        assertTrue(registered.isEphemeral());
        assertEquals("az1", registered.getMetadata().get("zone"));
        assertEquals("native", registered.getMetadata().get("transportType"));

        Invocation list = recorder.first("selectInstances");
        assertNotNull(list);
        assertEquals("racerpc-it", list.args[1]);
        assertEquals(Collections.singletonList("gray"), list.args[2]);
        assertEquals(Boolean.TRUE, list.args[3]);

        Invocation subscribe = recorder.first("subscribe");
        assertNotNull(subscribe);
        assertEquals("racerpc-it", subscribe.args[1]);
        assertEquals(Collections.singletonList("gray"), subscribe.args[2]);
        assertTrue(subscribe.args[3] instanceof EventListener);

        Invocation unsubscribe = recorder.first("unsubscribe");
        assertNotNull(unsubscribe);
        assertEquals("racerpc-it", unsubscribe.args[1]);
        assertEquals(Collections.singletonList("gray"), unsubscribe.args[2]);
    }

    @Test
    public void fansOutAndUnsubscribesOneListenerWithoutDroppingOthers() throws Exception {
        Recorder recorder = new Recorder();
        NacosRegistry registry = new NacosRegistry(recorder.namingService(), "racerpc-it", "gray");
        List<Integer> firstSizes = new ArrayList<Integer>();
        List<Integer> secondSizes = new ArrayList<Integer>();
        NotifyListener first = (key, instances) -> firstSizes.add(instances.size());
        NotifyListener second = (key, instances) -> secondSizes.add(instances.size());

        registry.subscribe(SERVICE_KEY, SubscribeOptions.defaultInstance(), first);
        registry.subscribe(SERVICE_KEY, SubscribeOptions.defaultInstance(), second);
        assertEquals(1, recorder.count("subscribe"));

        recorder.fire(Collections.singletonList(nacosInstance(18881)));
        assertEquals(Collections.singletonList(1), firstSizes);
        assertEquals(Collections.singletonList(1), secondSizes);

        registry.unsubscribe(SERVICE_KEY, first);
        assertEquals(0, recorder.count("unsubscribe"));
        recorder.fire(Arrays.asList(nacosInstance(18881), nacosInstance(18882)));
        assertEquals(1, firstSizes.size());
        assertEquals(Arrays.asList(1, 2), secondSizes);

        registry.unsubscribe(SERVICE_KEY, second);
        assertEquals(1, recorder.count("unsubscribe"));
    }

    @Test
    public void unregisterKeepsPersistentInstanceSemantics() throws Exception {
        Recorder recorder = new Recorder();
        NacosRegistry registry = new NacosRegistry(recorder.namingService(), "racerpc-it", "gray");
        InstanceInfo instance = new InstanceInfo()
                .setServiceKey(SERVICE_KEY)
                .setHost("10.0.0.8")
                .setPort(18888);

        registry.register(instance, new RegisterOptions()
                .setConsistencyLevel(ConsistencyLevel.CP)
                .setEphemeral(false));
        registry.unregister(instance);

        Invocation deregister = recorder.first("deregisterInstance");
        assertNotNull(deregister);
        assertEquals(SERVICE_KEY, deregister.args[0]);
        assertEquals("racerpc-it", deregister.args[1]);
        Instance removed = (Instance) deregister.args[2];
        assertEquals("gray", removed.getClusterName());
        assertFalse(removed.isEphemeral());
    }

    private static final class Invocation {
        private final String method;
        private final Object[] args;

        private Invocation(String method, Object[] args) {
            this.method = method;
            this.args = args;
        }
    }

    private static Instance nacosInstance(int port) {
        Instance instance = new Instance();
        instance.setIp("10.0.0.8");
        instance.setPort(port);
        instance.setWeight(1.0d);
        return instance;
    }

    private static final class Recorder {
        private final List<Invocation> invocations = new ArrayList<Invocation>();
        private final List<EventListener> subscribers = new ArrayList<EventListener>();

        private NamingService namingService() {
            InvocationHandler handler = new InvocationHandler() {
                @Override
                public Object invoke(Object proxy, Method method, Object[] args) {
                    invocations.add(new Invocation(method.getName(), args));
                    if ("subscribe".equals(method.getName()) && args != null
                            && args.length > 3 && args[3] instanceof EventListener) {
                        subscribers.add((EventListener) args[3]);
                    }
                    Class<?> type = method.getReturnType();
                    if (type == List.class) return new ArrayList<Object>();
                    if (type == boolean.class) return Boolean.FALSE;
                    if (type == int.class) return Integer.valueOf(0);
                    return null;
                }
            };
            return (NamingService) Proxy.newProxyInstance(
                    NamingService.class.getClassLoader(),
                    new Class<?>[]{NamingService.class},
                    handler);
        }

        private Invocation first(String method) {
            for (Invocation invocation : invocations) {
                if (method.equals(invocation.method)) {
                    return invocation;
                }
            }
            return null;
        }

        private int count(String method) {
            int count = 0;
            for (Invocation invocation : invocations) {
                if (method.equals(invocation.method)) {
                    count++;
                }
            }
            return count;
        }

        private void fire(List<Instance> instances) {
            for (EventListener listener : new ArrayList<EventListener>(subscribers)) {
                listener.onEvent(new NamingEvent(SERVICE_KEY, instances));
            }
        }
    }
}
