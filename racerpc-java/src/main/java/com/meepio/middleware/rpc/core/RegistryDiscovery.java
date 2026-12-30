package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.NotifyListener;
import com.meepio.middleware.rpc.registry.Registry;
import com.meepio.middleware.rpc.registry.SubscribeOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * 服务发现封装：每个 serviceKey 首次使用时订阅注册中心并保存本地快照，之后直接读快照。
 * <p>
 * 注册中心推送实例变更时刷新快照，RPC 调用不再逐次查询注册中心。订阅失败或首次快照尚未就绪时
 * 降级为直接调用 {@link Registry#list(String)}，并按 {@code subscribeRetryMillis} 重试订阅。
 */
public class RegistryDiscovery implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RegistryDiscovery.class);

    private static final long DEFAULT_SUBSCRIBE_RETRY_MILLIS = 30_000L;

    private final Registry registry;
    private final long subscribeRetryMillis;
    private final ConcurrentMap<String, CacheEntry> entries = new ConcurrentHashMap<String, CacheEntry>();
    private volatile boolean closed;

    public RegistryDiscovery(Registry registry) {
        this(registry, DEFAULT_SUBSCRIBE_RETRY_MILLIS);
    }

    RegistryDiscovery(Registry registry, long subscribeRetryMillis) {
        this.registry = registry;
        this.subscribeRetryMillis = Math.max(0L, subscribeRetryMillis);
    }

    public List<InstanceInfo> listInstances(String serviceKey) {
        if (registry == null || serviceKey == null || serviceKey.isEmpty()) {
            return Collections.emptyList();
        }
        CacheEntry entry = entry(serviceKey);
        List<InstanceInfo> snapshot = entry.instances;
        if (snapshot != null) {
            return snapshot;
        }
        if (!closed) {
            seed(entry, serviceKey);
            snapshot = entry.instances;
        }
        return snapshot != null ? snapshot : listDirectly(serviceKey);
    }

    /** Older registrations without a protocol identify native RACE providers. */
    public List<InstanceInfo> listInstances(String serviceKey, String protocol) {
        return listInstances(serviceKey).stream()
                .filter(i -> protocol.equals(i.getTransportType() == null || i.getTransportType().isEmpty()
                        ? "native" : i.getTransportType()))
                .collect(Collectors.toList());
    }

    public Registry getRegistry() {
        return registry;
    }

    /**
     * 预订阅并返回当前快照（可能为空）：触发注册中心订阅，不等待推送；用于启动预热。
     */
    public List<InstanceInfo> prewarm(String serviceKey) {
        if (registry == null || serviceKey == null || serviceKey.isEmpty()) {
            return Collections.emptyList();
        }
        CacheEntry entry = entry(serviceKey);
        if (!closed) {
            seed(entry, serviceKey);
        }
        List<InstanceInfo> snapshot = entry.instances;
        return snapshot != null ? snapshot : Collections.emptyList();
    }

    /**
     * 注册实例视图变更监听（实例上线/下线/权重变化）；同一 serviceKey 可注册多个监听。
     * 监听回调在注册中心推送线程执行，监听实现必须快速返回，不能阻塞或做阻塞 IO。
     */
    public void addViewListener(String serviceKey, Consumer<List<InstanceInfo>> listener) {
        if (serviceKey == null || serviceKey.isEmpty() || listener == null) {
            return;
        }
        CacheEntry entry = entry(serviceKey);
        if (!entry.viewListeners.contains(listener)) {
            entry.viewListeners.add(listener);
        }
        if (!closed) {
            seed(entry, serviceKey);
        }
        List<InstanceInfo> snapshot = entry.instances;
        if (snapshot != null) {
            try {
                listener.accept(snapshot);
            } catch (RuntimeException e) {
                log.warn("racerpc discovery view listener failed for {}: {}", serviceKey, e.getMessage());
            }
        }
    }

    /** 移除实例视图变更监听。 */
    public void removeViewListener(String serviceKey, Consumer<List<InstanceInfo>> listener) {
        if (serviceKey == null || listener == null) {
            return;
        }
        CacheEntry entry = entries.get(serviceKey);
        if (entry != null) {
            entry.viewListeners.remove(listener);
        }
    }

    private static void notifyViewListeners(CacheEntry entry, String serviceKey, List<InstanceInfo> snapshot) {
        if (entry.viewListeners.isEmpty()) {
            return;
        }
        for (Consumer<List<InstanceInfo>> listener : entry.viewListeners) {
            try {
                listener.accept(snapshot);
            } catch (RuntimeException e) {
                log.warn("racerpc discovery view listener failed for {}: {}", serviceKey, e.getMessage());
            }
        }
    }

    @Override
    public void close() {
        closed = true;
        for (Map.Entry<String, CacheEntry> entry : entries.entrySet()) {
            if (entry.getValue().subscribed) {
                unsubscribe(entry.getKey(), entry.getValue().listener);
            }
        }
        entries.clear();
    }

    private CacheEntry entry(String serviceKey) {
        CacheEntry entry = entries.get(serviceKey);
        if (entry != null) {
            return entry;
        }
        CacheEntry created = new CacheEntry();
        CacheEntry raced = entries.putIfAbsent(serviceKey, created);
        return raced != null ? raced : created;
    }

    private void seed(CacheEntry entry, String serviceKey) {
        synchronized (entry.lock) {
            if (entry.instances != null || closed) {
                return;
            }
            long now = System.currentTimeMillis();
            if (entry.subscribed || now < entry.retryAtMillis) {
                return;
            }
            long updatesBefore = entry.updates.get();
            try {
                NotifyListener listener = (key, instances) -> {
                    entry.updates.incrementAndGet();
                    List<InstanceInfo> snapshot = immutableCopy(instances);
                    entry.instances = snapshot;
                    notifyViewListeners(entry, serviceKey, snapshot);
                };
                entry.listener = listener;
                registry.subscribe(serviceKey, SubscribeOptions.defaultInstance(), listener);
                entry.subscribed = true;
                log.info("registry subscribed: {}", serviceKey);
            } catch (RuntimeException e) {
                entry.retryAtMillis = now + subscribeRetryMillis;
                log.warn("registry subscribe failed, fall back to direct list: {}", serviceKey, e);
                return;
            }
            if (closed) {
                unsubscribe(serviceKey, entry.listener);
                entry.subscribed = false;
                return;
            }
            if (entry.updates.get() == updatesBefore) {
                // 有些注册中心订阅成功后才开始推送，先取一次初始列表；取列表期间收到推送则不覆盖。
                List<InstanceInfo> initial = listDirectly(serviceKey);
                if (entry.updates.get() == updatesBefore) {
                    entry.instances = initial;
                }
            }
        }
    }

    private List<InstanceInfo> listDirectly(String serviceKey) {
        try {
            return immutableCopy(registry.list(serviceKey));
        } catch (RuntimeException e) {
            log.warn("registry list failed: {}", serviceKey, e);
            return Collections.emptyList();
        }
    }

    private void unsubscribe(String serviceKey, NotifyListener listener) {
        try {
            registry.unsubscribe(serviceKey, listener);
        } catch (RuntimeException e) {
            log.warn("registry unsubscribe failed: {}", serviceKey, e);
        }
    }

    private static List<InstanceInfo> immutableCopy(List<InstanceInfo> instances) {
        if (instances == null || instances.isEmpty()) {
            return Collections.emptyList();
        }
        return Collections.unmodifiableList(new ArrayList<InstanceInfo>(instances));
    }

    private static final class CacheEntry {
        private final Object lock = new Object();
        private final AtomicLong updates = new AtomicLong();
        private volatile List<InstanceInfo> instances;
        private volatile NotifyListener listener;
        private volatile boolean subscribed;
        private volatile long retryAtMillis;
        private final CopyOnWriteArrayList<Consumer<List<InstanceInfo>>> viewListeners = new CopyOnWriteArrayList<Consumer<List<InstanceInfo>>>();
    }
}
