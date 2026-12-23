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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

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

    private final NamingService namingService;
    /** serviceKey -> 最近一次缓存实例列表，注册中心故障时兜底 */
    private final ConcurrentMap<String, List<InstanceInfo>> cache = new ConcurrentHashMap<String, List<InstanceInfo>>();
    /** serviceKey -> Nacos EventListener（subscribe 注册的，unsubscribe 时反注册） */
    private final ConcurrentMap<String, EventListener> listeners = new ConcurrentHashMap<String, EventListener>();

    public NacosRegistry(RegistryConfig config) {
        try {
            java.util.Properties props = new java.util.Properties();
            if (config.getExtra() != null) props.putAll(config.getExtra());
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
            this.namingService = NamingFactory.createNamingService(props);
            log.info("nacos registry connected: {}", config.getAddress());
        } catch (NacosException e) {
            throw new RegistryException("init nacos namingService failed: " + config.getAddress(), e);
        }
    }

    @Override
    public void register(InstanceInfo instance, RegisterOptions opts) throws RegistryException {
        try {
            Instance nacosInstance = toNacosInstance(instance, opts);
            // AP=临时实例(ephemeral=true)，CP=持久实例(ephemeral=false)
            nacosInstance.setEphemeral(opts.getConsistencyLevel() != ConsistencyLevel.CP);
            namingService.registerInstance(instance.getServiceKey(), nacosInstance);
            log.info("nacos registered: {} @ {}", instance.getServiceKey(), instance.address());
        } catch (NacosException e) {
            throw new RegistryException("nacos register failed: " + instance.getServiceKey(), e);
        }
    }

    @Override
    public void unregister(InstanceInfo instance) throws RegistryException {
        try {
            namingService.deregisterInstance(instance.getServiceKey(), instance.getHost(), instance.getPort());
            cache.remove(instance.getServiceKey());
        } catch (NacosException e) {
            throw new RegistryException("nacos unregister failed: " + instance.getServiceKey(), e);
        }
    }

    @Override
    public void subscribe(String serviceKey, SubscribeOptions opts, final NotifyListener listener) throws RegistryException {
        try {
            EventListener el = new EventListener() {
                @Override
                public void onEvent(Event event) {
                    if (event instanceof NamingEvent) {
                        List<Instance> instances = ((NamingEvent) event).getInstances();
                        List<InstanceInfo> list = convert(instances, serviceKey);
                        cache.put(serviceKey, list);
                        listener.notify(serviceKey, list);
                    }
                }
            };
            namingService.subscribe(serviceKey, el);
            listeners.put(serviceKey, el);
            log.info("nacos subscribed: {}", serviceKey);
        } catch (NacosException e) {
            throw new RegistryException("nacos subscribe failed: " + serviceKey, e);
        }
    }

    @Override
    public void unsubscribe(String serviceKey) {
        EventListener el = listeners.remove(serviceKey);
        if (el != null) {
            try {
                namingService.unsubscribe(serviceKey, el);
            } catch (NacosException e) {
                log.warn("nacos unsubscribe failed: {}", serviceKey, e);
            }
        }
    }

    @Override
    public List<InstanceInfo> list(String serviceKey) {
        try {
            List<Instance> instances = namingService.selectInstances(serviceKey, true);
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
        try {
            namingService.shutDown();
        } catch (NacosException e) {
            log.warn("nacos shutDown failed", e);
        }
    }

    private Instance toNacosInstance(InstanceInfo info, RegisterOptions opts) {
        Instance ins = new Instance();
        ins.setIp(info.getHost());
        ins.setPort(info.getPort());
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
                    .setWeight((int) ins.getWeight());
            Map<String, String> meta = ins.getMetadata();
            if (meta != null && meta.get("transportType") != null) {
                info.setTransportType(meta.get("transportType"));
            }
            info.setMetadata(meta);
            result.add(info);
        }
        return result;
    }
}
