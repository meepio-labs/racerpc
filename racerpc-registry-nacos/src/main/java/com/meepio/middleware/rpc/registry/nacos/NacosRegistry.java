package com.meepio.middleware.rpc.registry.nacos;

import com.meepio.middleware.rpc.protocol.ConsistencyLevel;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.NotifyListener;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.registry.Registry;
import com.meepio.middleware.rpc.registry.RegistryConfig;
import com.meepio.middleware.rpc.registry.RegistryException;
import com.meepio.middleware.rpc.registry.SubscribeOptions;
import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.naming.NamingFactory;
import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.listener.Event;
import com.alibaba.nacos.api.naming.listener.EventListener;
import com.alibaba.nacos.api.naming.listener.NamingEvent;
import com.alibaba.nacos.api.naming.pojo.Instance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Nacos Registry 适配。
 * <p>
 * AP：临时实例（Nacos Distro 协议，心跳保活，可用性优先）—— 实例发现默认
 * CP：持久实例（Nacos Raft 协议，强一致）—— 方法级覆盖时使用
 * <p>
 * 本地缓存兜底：list 时若 Nacos 查询失败，返回上次缓存实例列表。
 */
public class NacosRegistry implements Registry {

    private static final Logger log = LoggerFactory.getLogger(NacosRegistry.class);

    static final String DEFAULT_GROUP = "DEFAULT_GROUP";
    static final String DEFAULT_CLUSTER = "DEFAULT";

    private final NamingService namingService;
    private final String groupName;
    private final String clusterName;
    /** serviceKey -> 最近一次缓存实例列表，注册中心故障时兜底 */
    private final ConcurrentMap<String, List<InstanceInfo>> cache = new ConcurrentHashMap<String, List<InstanceInfo>>();
    /** serviceKey -> 一个共享 Nacos 订阅及其本地监听器集合。 */
    private final ConcurrentMap<String, Subscription> subscriptions =
            new ConcurrentHashMap<String, Subscription>();
    private final Object subscriptionLock = new Object();
    /** serviceKey@host:port -> 注册时的临时实例语义，注销时必须保持一致 */
    private final ConcurrentMap<String, Boolean> ephemeralByInstance = new ConcurrentHashMap<String, Boolean>();

    public NacosRegistry(RegistryConfig config) {
        try {
            java.util.Properties props = new java.util.Properties();
            if (config.getExtra() != null) props.putAll(config.getExtra());
            // group / cluster 是 RaceRPC 的适配层语义，不交给 Nacos client 解析。
            props.remove("group");
            props.remove("groupName");
            props.remove("cluster");
            props.remove("clusterName");
            props.setProperty("serverAddr", config.getAddress());
            if (config.getNamespace() != null) {
                props.setProperty("namespace", config.getNamespace());
            }
            if (config.getUsername() != null) {
                props.setProperty("username", config.getUsername());
            }
            if (config.getPassword() != null) {
                props.setProperty("password", config.getPassword());
            }
            this.groupName = resolveGroup(config);
            this.clusterName = resolveCluster(config);
            this.namingService = NamingFactory.createNamingService(props);
            log.info("nacos registry connected: {} group={} cluster={}",
                    config.getAddress(), groupName, clusterName);
        } catch (NacosException e) {
            throw new RegistryException("init nacos namingService failed: " + config.getAddress(), e);
        }
    }

    NacosRegistry(NamingService namingService, String groupName, String clusterName) {
        if (namingService == null) {
            throw new IllegalArgumentException("namingService required");
        }
        this.namingService = namingService;
        this.groupName = normalize(groupName, DEFAULT_GROUP);
        this.clusterName = normalize(clusterName, DEFAULT_CLUSTER);
    }

    @Override
    public void register(InstanceInfo instance, RegisterOptions opts) throws RegistryException {
        try {
            Instance nacosInstance = toNacosInstance(instance, opts);
            // AP=临时实例(ephemeral=true)，CP=持久实例(ephemeral=false)
            nacosInstance.setEphemeral(opts.getConsistencyLevel() != ConsistencyLevel.CP);
            namingService.registerInstance(instance.getServiceKey(), groupName, nacosInstance);
            ephemeralByInstance.put(instanceKey(instance), nacosInstance.isEphemeral());
            log.info("nacos registered: {} @ {}", instance.getServiceKey(), instance.address());
        } catch (NacosException e) {
            throw new RegistryException("nacos register failed: " + instance.getServiceKey(), e);
        }
    }

    @Override
    public void unregister(InstanceInfo instance) throws RegistryException {
        try {
            Boolean registered = ephemeralByInstance.remove(instanceKey(instance));
            Instance nacosInstance = new Instance();
            nacosInstance.setIp(instance.getHost());
            nacosInstance.setPort(instance.getPort());
            nacosInstance.setClusterName(clusterName);
            nacosInstance.setEphemeral(registered == null || registered.booleanValue());
            namingService.deregisterInstance(instance.getServiceKey(), groupName, nacosInstance);
            cache.remove(instance.getServiceKey());
        } catch (NacosException e) {
            throw new RegistryException("nacos unregister failed: " + instance.getServiceKey(), e);
        }
    }

    @Override
    public void subscribe(String serviceKey, SubscribeOptions opts, NotifyListener listener) throws RegistryException {
        if (serviceKey == null || serviceKey.isEmpty() || listener == null) {
            throw new IllegalArgumentException("serviceKey and listener are required");
        }
        synchronized (subscriptionLock) {
            Subscription subscription = subscriptions.get(serviceKey);
            if (subscription == null) {
                subscription = new Subscription();
                subscriptions.put(serviceKey, subscription);
            }
            subscription.listeners.add(listener);
            if (subscription.eventListener != null) {
                return;
            }
            final Subscription target = subscription;
            EventListener eventListener = new EventListener() {
                @Override
                public void onEvent(Event event) {
                    if (event instanceof NamingEvent) {
                        List<Instance> instances = ((NamingEvent) event).getInstances();
                        List<InstanceInfo> list = convert(instances, serviceKey);
                        cache.put(serviceKey, list);
                        target.publish(serviceKey, list);
                    }
                }
            };
            try {
                namingService.subscribe(serviceKey, groupName,
                        Collections.singletonList(clusterName), eventListener);
                subscription.eventListener = eventListener;
                log.info("nacos subscribed: {}", serviceKey);
            } catch (NacosException e) {
                subscription.listeners.remove(listener);
                if (subscription.listeners.isEmpty()) {
                    subscriptions.remove(serviceKey, subscription);
                }
                throw new RegistryException("nacos subscribe failed: " + serviceKey, e);
            }
        }
    }

    @Override
    public void unsubscribe(String serviceKey) {
        Subscription subscription;
        synchronized (subscriptionLock) {
            subscription = subscriptions.remove(serviceKey);
        }
        if (subscription != null) {
            subscription.listeners.clear();
            unsubscribeNative(serviceKey, subscription.eventListener);
        }
    }

    @Override
    public void unsubscribe(String serviceKey, NotifyListener listener) {
        EventListener eventListener = null;
        synchronized (subscriptionLock) {
            Subscription subscription = subscriptions.get(serviceKey);
            if (subscription == null || listener == null || !subscription.listeners.remove(listener)) {
                return;
            }
            if (subscription.listeners.isEmpty() && subscriptions.remove(serviceKey, subscription)) {
                eventListener = subscription.eventListener;
            }
        }
        unsubscribeNative(serviceKey, eventListener);
    }

    @Override
    public List<InstanceInfo> list(String serviceKey) {
        try {
            List<Instance> instances = namingService.selectInstances(
                    serviceKey, groupName, Collections.singletonList(clusterName), true);
            List<InstanceInfo> list = convert(instances, serviceKey);
            cache.put(serviceKey, list);
            return list;
        } catch (NacosException e) {
            log.warn("nacos list failed, fallback to cache: {}", serviceKey, e);
            List<InstanceInfo> cached = cache.get(serviceKey);
            return cached != null ? cached : new ArrayList<InstanceInfo>();
        }
    }

    @Override
    public void close() {
        subscriptions.clear();
        cache.clear();
        ephemeralByInstance.clear();
        try {
            namingService.shutDown();
        } catch (NacosException e) {
            log.warn("nacos shutDown failed", e);
        }
    }

    private void unsubscribeNative(String serviceKey, EventListener eventListener) {
        if (eventListener == null) {
            return;
        }
        try {
            namingService.unsubscribe(serviceKey, groupName,
                    Collections.singletonList(clusterName), eventListener);
        } catch (NacosException e) {
            log.warn("nacos unsubscribe failed: {}", serviceKey, e);
        }
    }

    private final class Subscription {

        private final CopyOnWriteArrayList<NotifyListener> listeners =
                new CopyOnWriteArrayList<NotifyListener>();
        private volatile EventListener eventListener;

        private void publish(String serviceKey, List<InstanceInfo> instances) {
            for (NotifyListener listener : listeners) {
                try {
                    listener.notify(serviceKey, instances);
                } catch (RuntimeException e) {
                    log.warn("nacos listener failed: {}", serviceKey, e);
                }
            }
        }
    }

    private Instance toNacosInstance(InstanceInfo info, RegisterOptions opts) {
        Instance ins = new Instance();
        ins.setIp(info.getHost());
        ins.setPort(info.getPort());
        ins.setClusterName(clusterName);
        ins.setWeight(info.getWeight());
        Map<String, String> meta = new HashMap<String, String>();
        if (info.getTransportType() != null) {
            meta.put("transportType", info.getTransportType());
        }
        if (info.getMetadata() != null) {
            meta.putAll(info.getMetadata());
        }
        ins.setMetadata(meta);
        return ins;
    }

    private List<InstanceInfo> convert(List<Instance> instances, String serviceKey) {
        List<InstanceInfo> result = new ArrayList<InstanceInfo>();
        if (instances == null) {
            return result;
        }
        for (Instance ins : instances) {
            InstanceInfo info = new InstanceInfo()
                    .setServiceKey(serviceKey)
                    .setHost(ins.getIp())
                    .setPort(ins.getPort())
                    .setWeight(ins.getWeight());
            Map<String, String> meta = ins.getMetadata();
            if (meta != null && meta.get("transportType") != null) {
                info.setTransportType(meta.get("transportType"));
            }
            info.setMetadata(meta);
            result.add(info);
        }
        return result;
    }

    static String resolveGroup(RegistryConfig config) {
        return normalize(resolveExtra(config, "group", "groupName"), DEFAULT_GROUP);
    }

    static String resolveCluster(RegistryConfig config) {
        return normalize(resolveExtra(config, "cluster", "clusterName"), DEFAULT_CLUSTER);
    }

    private static String resolveExtra(RegistryConfig config, String first, String second) {
        if (config == null || config.getExtra() == null) {
            return "";
        }
        String value = config.getExtra().get(first);
        if (value == null || value.trim().isEmpty()) {
            value = config.getExtra().get(second);
        }
        return value;
    }

    private static String normalize(String value, String fallback) {
        if (value == null || value.trim().isEmpty()) {
            return fallback;
        }
        return value.trim();
    }

    private static String instanceKey(InstanceInfo instance) {
        return instance.getServiceKey() + "@" + instance.address();
    }
}
