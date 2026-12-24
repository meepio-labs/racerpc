package com.meepio.middleware.rpc.registry;

import com.meepio.middleware.rpc.protocol.ConsistencyLevel;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 进程内静态注册中心：用于开发联调与单元测试，不依赖外部 Nacos。
 * 生产请使用 NacosRegistry。
 */
public class StaticRegistry implements Registry {

    private final Map<String, List<InstanceInfo>> store = new ConcurrentHashMap<String, List<InstanceInfo>>();
    private final Map<String, List<NotifyListener>> listeners = new ConcurrentHashMap<String, List<NotifyListener>>();

    @Override
    public void register(InstanceInfo instance, RegisterOptions opts) {
        List<InstanceInfo> list = store.computeIfAbsent(instance.getServiceKey(),
                k -> new CopyOnWriteArrayList<InstanceInfo>());
        if (!contains(list, instance)) {
            list.add(instance);
        }
        notifyListeners(instance.getServiceKey(), list);
    }

    @Override
    public void unregister(InstanceInfo instance) {
        List<InstanceInfo> list = store.get(instance.getServiceKey());
        if (list != null) {
            list.removeIf(i -> i.address().equals(instance.address()));
            notifyListeners(instance.getServiceKey(), list);
        }
    }

    @Override
    public void subscribe(String serviceKey, SubscribeOptions opts, NotifyListener listener) {
        listeners.computeIfAbsent(serviceKey, k -> new CopyOnWriteArrayList<NotifyListener>()).add(listener);
        List<InstanceInfo> current = store.get(serviceKey);
        if (current != null) {
            listener.notify(serviceKey, new ArrayList<InstanceInfo>(current));
        }
    }

    @Override
    public void unsubscribe(String serviceKey) {
        listeners.remove(serviceKey);
    }

    @Override
    public void unsubscribe(String serviceKey, NotifyListener listener) {
        if (listener == null) {
            return;
        }
        listeners.computeIfPresent(serviceKey, (key, current) -> {
            current.remove(listener);
            return current.isEmpty() ? null : current;
        });
    }

    @Override
    public List<InstanceInfo> list(String serviceKey) {
        List<InstanceInfo> list = store.get(serviceKey);
        if (list == null) {
            return Collections.emptyList();
        }
        return new ArrayList<InstanceInfo>(list);
    }

    @Override
    public void close() {
        store.clear();
        listeners.clear();
    }

    private void notifyListeners(String serviceKey, List<InstanceInfo> instances) {
        List<NotifyListener> ls = listeners.get(serviceKey);
        if (ls == null) return;
        List<InstanceInfo> snapshot = new ArrayList<InstanceInfo>(instances);
        for (NotifyListener l : ls) {
            try { l.notify(serviceKey, snapshot); } catch (Exception ignored) {}
        }
    }

    private boolean contains(List<InstanceInfo> list, InstanceInfo instance) {
        for (InstanceInfo i : list) {
            if (i.address().equals(instance.address())) return true;
        }
        return false;
    }
}
