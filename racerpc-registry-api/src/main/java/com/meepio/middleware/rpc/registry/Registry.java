package com.meepio.middleware.rpc.registry;

import java.util.List;

/**
 * 注册中心 SPI。所有实现必须支持本地缓存兜底：注册中心全挂时用缓存继续发现。
 */
public interface Registry {

    void register(InstanceInfo instance, RegisterOptions opts) throws RegistryException;

    void unregister(InstanceInfo instance) throws RegistryException;

    void subscribe(String serviceKey, SubscribeOptions opts, NotifyListener listener) throws RegistryException;

    void unsubscribe(String serviceKey);

    /** 当前实例列表（含本地缓存兜底） */
    List<InstanceInfo> list(String serviceKey);

    void close();
}
