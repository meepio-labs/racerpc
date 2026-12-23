package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.Registry;

import java.util.Collections;
import java.util.List;

/**
 * 服务发现封装：从 Registry 取实例列表（含本地缓存兜底）。
 */
public class RegistryDiscovery {

    private final Registry registry;

    public RegistryDiscovery(Registry registry) {
        this.registry = registry;
    }

    public List<InstanceInfo> listInstances(String serviceKey) {
        if (registry == null) {
            return Collections.emptyList();
        }
        List<InstanceInfo> list = registry.list(serviceKey);
        return list == null ? Collections.<InstanceInfo>emptyList() : list;
    }

    /** Older registrations without a protocol identify native RACE providers. */
    public List<InstanceInfo> listInstances(String serviceKey, String protocol) {
        return listInstances(serviceKey).stream()
                .filter(i -> protocol.equals(i.getTransportType() == null || i.getTransportType().isEmpty()
                        ? "native" : i.getTransportType()))
                .collect(java.util.stream.Collectors.toList());
    }

    public Registry getRegistry() {
        return registry;
    }
}
