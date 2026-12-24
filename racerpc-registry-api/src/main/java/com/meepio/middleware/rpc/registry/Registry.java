package com.meepio.middleware.rpc.registry;

import java.util.List;

/**
 * 注册中心 SPI。所有实现必须支持本地缓存兜底：注册中心全挂时用缓存继续发现。
 */
public interface Registry {

    void register(InstanceInfo instance, RegisterOptions opts) throws RegistryException;

    void unregister(InstanceInfo instance) throws RegistryException;

    void subscribe(String serviceKey, SubscribeOptions opts, NotifyListener listener) throws RegistryException;

    /** 取消该服务键上的全部监听器；需要只取消一个 Consumer 时使用重载方法。 */
    void unsubscribe(String serviceKey);

    /**
     * 只取消指定监听器，保留同一服务键上的其他订阅者。
     * <p>
     * 默认实现退化为 {@link #unsubscribe(String)}，兼容按旧版 SPI 编译的第三方注册中心。
     * 内置适配器均覆盖此方法，按监听器精确退订。
     */
    default void unsubscribe(String serviceKey, NotifyListener listener) {
        unsubscribe(serviceKey);
    }

    /** 当前实例列表（含本地缓存兜底） */
    List<InstanceInfo> list(String serviceKey);

    void close();
}
