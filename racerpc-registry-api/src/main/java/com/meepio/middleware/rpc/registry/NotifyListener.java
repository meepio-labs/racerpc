package com.meepio.middleware.rpc.registry;

import java.util.List;

/**
 * 服务实例变更监听器。
 */
public interface NotifyListener {

    void notify(String serviceKey, List<InstanceInfo> instances);
}
