package com.meepio.middleware.rpc.registry.zookeeper;

import com.google.gson.Gson;
import com.google.gson.JsonSyntaxException;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.NotifyListener;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.registry.Registry;
import com.meepio.middleware.rpc.registry.RegistryConfig;
import com.meepio.middleware.rpc.registry.RegistryException;
import com.meepio.middleware.rpc.registry.SubscribeOptions;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.curator.framework.state.ConnectionStateListener;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * ZooKeeper Registry 适配。
 * <p>
 * 路径布局：{@code <basePath>/<base64url(serviceKey)>/<host>_<port>-0000000000}。
 * Provider 节点使用 EPHEMERAL_SEQUENTIAL，会话断开后由 ZooKeeper 自动清理。
 * 订阅使用一次性 child watcher，每次事件后重新挂载，并保留本地缓存兜底。
 * <p>
 * 配置项（extra）：
 * <ul>
 *   <li>{@code basePath}：根路径，默认 {@code /racerpc}；配置 namespace 时追加为 {@code /racerpc/<namespace>}。</li>
 *   <li>{@code sessionTimeoutMs}：会话超时，默认 30000。</li>
 *   <li>{@code connectionTimeoutMs}：建连超时，默认 15000。</li>
 * </ul>
 */
public class ZookeeperRegistry implements Registry {

    private static final Logger log = LoggerFactory.getLogger(ZookeeperRegistry.class);
    private static final String DEFAULT_BASE_PATH = "/racerpc";

    private final CuratorFramework client;
    private final String basePath;
    private final Gson gson = new Gson();
    private final ConcurrentMap<String, List<InstanceInfo>> cache = new ConcurrentHashMap<String, List<InstanceInfo>>();
    private final ConcurrentMap<String, ServiceWatch> watches = new ConcurrentHashMap<String, ServiceWatch>();
    private final Object subscriptionLock = new Object();
    private final ConcurrentMap<String, InstanceInfo> registered = new ConcurrentHashMap<String, InstanceInfo>();
    private final ConcurrentMap<String, String> registeredPaths = new ConcurrentHashMap<String, String>();
    private final Set<String> needsReregister = Collections.newSetFromMap(new ConcurrentHashMap<String, Boolean>());
    private final ExecutorService maintenance = Executors.newSingleThreadExecutor(runnable -> {
        Thread thread = new Thread(runnable, "racerpc-zk-registry");
        thread.setDaemon(true);
        return thread;
    });
    private final Object registrationLock = new Object();
    private volatile boolean closed;

    public ZookeeperRegistry(RegistryConfig config) {
        if (config == null || isBlank(config.getAddress())) {
            throw new IllegalArgumentException("rpc.registry.address is required for ZooKeeper");
        }
        int sessionTimeoutMs = intExtra(config, "sessionTimeoutMs", 30000);
        int connectionTimeoutMs = intExtra(config, "connectionTimeoutMs", 15000);
        this.basePath = resolveBasePath(config);
        this.client = CuratorFrameworkFactory.builder()
                .connectString(config.getAddress().trim())
                .sessionTimeoutMs(sessionTimeoutMs)
                .connectionTimeoutMs(connectionTimeoutMs)
                .retryPolicy(new ExponentialBackoffRetry(1000, 3))
                .build();
        this.client.getConnectionStateListenable().addListener(new ConnectionStateListener() {
            @Override
            public void stateChanged(CuratorFramework framework, ConnectionState state) {
                onConnectionState(state);
            }
        });
        this.client.start();
        try {
            if (!this.client.blockUntilConnected(connectionTimeoutMs, TimeUnit.MILLISECONDS)) {
                this.client.close();
                throw new RegistryException("connect ZooKeeper timed out: " + config.getAddress());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            this.client.close();
            throw new RegistryException("connect ZooKeeper interrupted: " + config.getAddress(), e);
        }
        log.info("zookeeper registry connected: {} basePath={}", config.getAddress(), basePath);
    }

    @Override
    public void register(InstanceInfo instance, RegisterOptions opts) throws RegistryException {
        validate(instance);
        synchronized (registrationLock) {
            try {
                String key = instanceKey(instance);
                String previous = registeredPaths.remove(key);
                deleteQuietly(previous);
                registered.put(key, instance);
                registeredPaths.put(key, createEphemeral(instance));
                needsReregister.remove(key);
                log.info("zookeeper registered: {} @ {}", instance.getServiceKey(), instance.address());
            } catch (Exception e) {
                throw new RegistryException("zookeeper register failed: " + instance.getServiceKey(), e);
            }
        }
    }

    @Override
    public void unregister(InstanceInfo instance) throws RegistryException {
        if (instance == null) {
            return;
        }
        synchronized (registrationLock) {
            String key = instanceKey(instance);
            registered.remove(key);
            needsReregister.remove(key);
            String tracked = registeredPaths.remove(key);
            try {
                if (tracked != null) {
                    deleteQuietly(tracked);
                    log.info("zookeeper unregistered: {} @ {}", instance.getServiceKey(), instance.address());
                    return;
                }
                deleteMatchingNodes(instance);
            } catch (Exception e) {
                throw new RegistryException("zookeeper unregister failed: " + instance.getServiceKey(), e);
            }
        }
    }

    @Override
    public void subscribe(String serviceKey, SubscribeOptions opts, NotifyListener listener) throws RegistryException {
        if (isBlank(serviceKey) || listener == null) {
            throw new IllegalArgumentException("serviceKey and listener are required");
        }
        ServiceWatch watch;
        while (true) {
            synchronized (subscriptionLock) {
                watch = watches.get(serviceKey);
                if (watch == null) {
                    watch = new ServiceWatch(serviceKey);
                    watches.put(serviceKey, watch);
                }
            }
            if (watch.addListener(listener)) {
                break;
            }
            synchronized (subscriptionLock) {
                watches.remove(serviceKey, watch);
            }
        }
        try {
            ensureServicePath(serviceKey);
        } catch (Exception e) {
            removeListener(serviceKey, watch, listener);
            throw new RegistryException("zookeeper subscribe failed: " + serviceKey, e);
        }
        watch.refresh();
        log.info("zookeeper subscribed: {}", serviceKey);
    }

    @Override
    public void unsubscribe(String serviceKey) {
        ServiceWatch watch;
        synchronized (subscriptionLock) {
            watch = watches.remove(serviceKey);
        }
        if (watch != null) {
            watch.close();
        }
    }

    @Override
    public void unsubscribe(String serviceKey, NotifyListener listener) {
        ServiceWatch watch;
        synchronized (subscriptionLock) {
            watch = watches.get(serviceKey);
        }
        if (watch != null) {
            removeListener(serviceKey, watch, listener);
        }
    }

    @Override
    public List<InstanceInfo> list(String serviceKey) {
        try {
            String path = servicePath(serviceKey);
            List<String> children = client.getChildren().forPath(path);
            List<InstanceInfo> list = readInstances(serviceKey, children);
            cache.put(serviceKey, list);
            return list;
        } catch (KeeperException.NoNodeException e) {
            List<InstanceInfo> empty = new ArrayList<InstanceInfo>();
            cache.put(serviceKey, empty);
            return empty;
        } catch (Exception e) {
            log.warn("zookeeper list failed, fallback to cache: {}", serviceKey, e);
            List<InstanceInfo> cached = cache.get(serviceKey);
            return cached != null ? cached : new ArrayList<InstanceInfo>();
        }
    }

    @Override
    public void close() {
        closed = true;
        synchronized (subscriptionLock) {
            for (ServiceWatch watch : watches.values()) {
                watch.close();
            }
            watches.clear();
        }
        maintenance.shutdownNow();
        client.close();
    }

    private void removeListener(String serviceKey, ServiceWatch watch, NotifyListener listener) {
        synchronized (subscriptionLock) {
            watch.removeListener(listener);
            if (watch.isEmpty() && watches.remove(serviceKey, watch)) {
                watch.close();
            }
        }
    }

    private void onConnectionState(ConnectionState state) {
        if (closed) {
            return;
        }
        if (state == ConnectionState.LOST) {
            needsReregister.addAll(registered.keySet());
            registeredPaths.clear();
            log.warn("zookeeper session {}; {} providers will be registered again",
                    state, needsReregister.size());
            return;
        }
        if (state == ConnectionState.RECONNECTED) {
            try {
                maintenance.submit(() -> {
                    if (closed) {
                        return;
                    }
                    reregisterAll();
                    for (ServiceWatch watch : watches.values()) {
                        watch.refresh();
                    }
                });
            } catch (RejectedExecutionException e) {
                log.debug("zookeeper registry already closed, skip reconnect maintenance");
            }
        }
    }

    private void reregisterAll() {
        if (needsReregister.isEmpty()) {
            return;
        }
        for (String key : new ArrayList<String>(needsReregister)) {
            InstanceInfo instance = registered.get(key);
            if (instance == null) {
                needsReregister.remove(key);
                continue;
            }
            synchronized (registrationLock) {
                try {
                    deleteQuietly(registeredPaths.remove(key));
                    registeredPaths.put(key, createEphemeral(instance));
                    needsReregister.remove(key);
                    log.info("zookeeper re-registered: {} @ {}", instance.getServiceKey(), instance.address());
                } catch (Exception e) {
                    log.warn("zookeeper re-register failed: {} @ {}", instance.getServiceKey(), instance.address(), e);
                }
            }
        }
    }

    private String createEphemeral(InstanceInfo instance) throws Exception {
        InstanceData data = new InstanceData();
        data.host = instance.getHost();
        data.port = instance.getPort();
        data.weight = instance.getWeight();
        data.transportType = instance.getTransportType();
        data.metadata = instance.getMetadata();
        String prefix = servicePath(instance.getServiceKey()) + "/" + nodePrefix(instance) + "-";
        return client.create()
                .creatingParentsIfNeeded()
                .withMode(CreateMode.EPHEMERAL_SEQUENTIAL)
                .forPath(prefix, gson.toJson(data).getBytes(StandardCharsets.UTF_8));
    }

    private void deleteMatchingNodes(InstanceInfo instance) throws Exception {
        String path = servicePath(instance.getServiceKey());
        List<String> children;
        try {
            children = client.getChildren().forPath(path);
        } catch (KeeperException.NoNodeException e) {
            return;
        }
        for (String child : children) {
            InstanceInfo found = readInstance(instance.getServiceKey(), path + "/" + child);
            if (found != null && found.getHost().equals(instance.getHost()) && found.getPort() == instance.getPort()) {
                deleteQuietly(path + "/" + child);
            }
        }
    }

    private List<InstanceInfo> readInstances(String serviceKey, List<String> children) {
        List<InstanceInfo> result = new ArrayList<InstanceInfo>();
        if (children == null) {
            return result;
        }
        String path = servicePath(serviceKey);
        for (String child : children) {
            InstanceInfo info = readInstance(serviceKey, path + "/" + child);
            if (info != null) {
                result.add(info);
            }
        }
        Collections.sort(result, new Comparator<InstanceInfo>() {
            @Override
            public int compare(InstanceInfo left, InstanceInfo right) {
                return left.address().compareTo(right.address());
            }
        });
        List<InstanceInfo> deduped = new ArrayList<InstanceInfo>();
        Set<String> seen = new LinkedHashSet<String>();
        for (InstanceInfo info : result) {
            if (seen.add(info.address())) {
                deduped.add(info);
            }
        }
        return deduped;
    }

    private InstanceInfo readInstance(String serviceKey, String path) {
        try {
            byte[] bytes = client.getData().forPath(path);
            InstanceData data = gson.fromJson(new String(bytes, StandardCharsets.UTF_8), InstanceData.class);
            if (data == null || isBlank(data.host) || data.port <= 0) {
                log.warn("zookeeper node ignored, invalid data: {}", path);
                return null;
            }
            return new InstanceInfo()
                    .setServiceKey(serviceKey)
                    .setHost(data.host)
                    .setPort(data.port)
                    .setWeight(data.weight)
                    .setTransportType(data.transportType)
                    .setMetadata(data.metadata);
        } catch (KeeperException.NoNodeException e) {
            return null;
        } catch (JsonSyntaxException e) {
            log.warn("zookeeper node ignored, malformed json: {}", path, e);
            return null;
        } catch (Exception e) {
            log.warn("zookeeper node read failed: {}", path, e);
            return null;
        }
    }

    private void ensureServicePath(String serviceKey) throws Exception {
        try {
            client.create().creatingParentsIfNeeded().withMode(CreateMode.PERSISTENT)
                    .forPath(servicePath(serviceKey));
        } catch (KeeperException.NodeExistsException ignored) {
            // 服务路径已由 Provider 或前一次订阅创建
        }
    }

    private String servicePath(String serviceKey) {
        String encoded = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(serviceKey.getBytes(StandardCharsets.UTF_8));
        return basePath + "/" + encoded;
    }

    private static String nodePrefix(InstanceInfo instance) {
        String address = instance.address().replace(':', '_').replace('/', '_');
        return address.replaceAll("[^A-Za-z0-9_.-]", "_");
    }

    private void deleteQuietly(String path) {
        if (path == null) {
            return;
        }
        try {
            client.delete().forPath(path);
        } catch (KeeperException.NoNodeException e) {
            // 已由会话清理或并发删除
        } catch (Exception e) {
            log.warn("zookeeper delete failed: {}", path, e);
        }
    }

    private static void validate(InstanceInfo instance) {
        if (instance == null || isBlank(instance.getServiceKey()) || isBlank(instance.getHost())
                || instance.getPort() <= 0) {
            throw new IllegalArgumentException("serviceKey, host and port are required");
        }
    }

    private static String resolveBasePath(RegistryConfig config) {
        String configured = config.getExtra() == null ? null : config.getExtra().get("basePath");
        if (!isBlank(configured)) {
            return normalizePath(configured);
        }
        String namespace = config.getNamespace();
        if (isBlank(namespace)) {
            return DEFAULT_BASE_PATH;
        }
        return normalizePath(DEFAULT_BASE_PATH + "/" + normalizeNamespace(namespace).replace('/', '-'));
    }

    // 去掉命名空间首尾的 '/'，避免拼出 "//" 导致 ZooKeeper 拒绝非法路径。
    private static String normalizeNamespace(String value) {
        String namespace = value == null ? "" : value.trim();
        while (namespace.startsWith("/")) {
            namespace = namespace.substring(1);
        }
        while (namespace.endsWith("/")) {
            namespace = namespace.substring(0, namespace.length() - 1);
        }
        return namespace;
    }

    private static String normalizePath(String value) {
        String path = value.trim().replaceAll("/{2,}", "/");
        if (!path.startsWith("/")) {
            path = "/" + path;
        }
        while (path.length() > 1 && path.endsWith("/")) {
            path = path.substring(0, path.length() - 1);
        }
        return path;
    }

    private static int intExtra(RegistryConfig config, String name, int fallback) {
        if (config.getExtra() == null) {
            return fallback;
        }
        String value = config.getExtra().get(name);
        if (isBlank(value)) {
            return fallback;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid " + name + ": " + value, e);
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }

    private static String instanceKey(InstanceInfo instance) {
        return instance.getServiceKey() + "@" + instance.address();
    }

    private static boolean sameInstances(List<InstanceInfo> left, List<InstanceInfo> right) {
        if (left == null || right == null) {
            return left == right;
        }
        if (left.size() != right.size()) {
            return false;
        }
        for (int i = 0; i < left.size(); i++) {
            InstanceInfo a = left.get(i);
            InstanceInfo b = right.get(i);
            if (!a.address().equals(b.address())
                    || Double.compare(a.getWeight(), b.getWeight()) != 0
                    || !String.valueOf(a.getTransportType()).equals(String.valueOf(b.getTransportType()))) {
                return false;
            }
        }
        return true;
    }

    private final class ServiceWatch implements Watcher {

        private final String serviceKey;
        private final CopyOnWriteArrayList<NotifyListener> listeners =
                new CopyOnWriteArrayList<NotifyListener>();
        private final Object notificationLock = new Object();
        private volatile boolean watchClosed;
        private volatile List<InstanceInfo> lastNotified;

        private ServiceWatch(String serviceKey) {
            this.serviceKey = serviceKey;
        }

        private boolean addListener(NotifyListener listener) {
            synchronized (notificationLock) {
                if (watchClosed) {
                    return false;
                }
                listeners.add(listener);
                List<InstanceInfo> current = lastNotified;
                if (current != null) {
                    notifyListener(listener, current);
                }
                return true;
            }
        }

        private void removeListener(NotifyListener listener) {
            listeners.remove(listener);
        }

        private boolean isEmpty() {
            return listeners.isEmpty();
        }

        @Override
        public void process(WatchedEvent event) {
            if (watchClosed) {
                return;
            }
            if (event.getState() == Event.KeeperState.Disconnected
                    || event.getState() == Event.KeeperState.Expired) {
                return;
            }
            refresh();
        }

        private synchronized void refresh() {
            if (watchClosed || closed) {
                return;
            }
            if (!client.getZookeeperClient().isConnected()) {
                return;
            }
            try {
                List<String> children = client.getChildren().usingWatcher(this).forPath(servicePath(serviceKey));
                publish(readInstances(serviceKey, children));
            } catch (KeeperException.NoNodeException e) {
                try {
                    ensureServicePath(serviceKey);
                    List<String> children = client.getChildren().usingWatcher(this).forPath(servicePath(serviceKey));
                    publish(readInstances(serviceKey, children));
                } catch (Exception retryFailed) {
                    log.warn("zookeeper watch re-arm failed: {}", serviceKey, retryFailed);
                    fallbackToCache();
                }
            } catch (Exception e) {
                log.warn("zookeeper watch refresh failed: {}", serviceKey, e);
                fallbackToCache();
            }
        }

        private void publish(List<InstanceInfo> instances) {
            synchronized (notificationLock) {
                if (watchClosed) {
                    return;
                }
                cache.put(serviceKey, instances);
                if (sameInstances(lastNotified, instances)) {
                    return;
                }
                lastNotified = instances;
                notifyListeners(instances);
            }
        }

        private void fallbackToCache() {
            synchronized (notificationLock) {
                if (watchClosed) {
                    return;
                }
                List<InstanceInfo> cached = cache.get(serviceKey);
                if (cached != null && !sameInstances(lastNotified, cached)) {
                    lastNotified = cached;
                    notifyListeners(cached);
                }
            }
        }

        private void notifyListeners(List<InstanceInfo> instances) {
            for (NotifyListener listener : listeners) {
                notifyListener(listener, instances);
            }
        }

        private void notifyListener(NotifyListener listener, List<InstanceInfo> instances) {
            try {
                listener.notify(serviceKey, instances);
            } catch (RuntimeException e) {
                log.warn("zookeeper listener failed: {}", serviceKey, e);
            }
        }

        private void close() {
            watchClosed = true;
        }
    }

    private static final class InstanceData {
        private String host;
        private int port;
        private double weight = 1.0d;
        private String transportType;
        private Map<String, String> metadata;
    }
}
