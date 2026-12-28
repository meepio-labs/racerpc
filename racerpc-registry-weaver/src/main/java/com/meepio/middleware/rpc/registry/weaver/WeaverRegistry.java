package com.meepio.middleware.rpc.registry.weaver;

import com.meepio.middleware.rpc.protocol.ConsistencyLevel;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.NotifyListener;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.registry.Registry;
import com.meepio.middleware.rpc.registry.RegistryConfig;
import com.meepio.middleware.rpc.registry.RegistryException;
import com.meepio.middleware.rpc.registry.SubscribeOptions;
import com.meepio.middleware.weaver.proto.HealthStatus;
import com.meepio.middleware.weaver.proto.InstanceAck;
import com.meepio.middleware.weaver.proto.InstanceKey;
import com.meepio.middleware.weaver.proto.InstanceRegistration;
import com.meepio.middleware.weaver.proto.InstanceView;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.WeaverClient;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import com.meepio.middleware.weaver.sdk.cp.PersistentInstanceRegistration;
import com.meepio.middleware.weaver.sdk.subscription.ServiceViewListener;
import com.meepio.middleware.weaver.sdk.subscription.SubscriptionHandle;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * RaceRPC Registry SPI 的 Weaver 注册中心适配器（Java 版本）。
 *
 * <p>能力映射：</p>
 * <ul>
 *   <li>注册/注销：支持 AP 临时实例与 CP 持久实例两种模式——AP 走 Weaver Java SDK 的
 *       {@code OpenSession} + {@code Register}/{@code Deregister}，断连或服务端清理后自动摘除；
 *       CP 走 Weaver CP 控制面 {@code PUT_PERSISTENT_INSTANCE}/{@code DELETE_PERSISTENT_INSTANCE}，
 *       不随会话关闭自动删除；</li>
 *   <li>订阅：使用 Weaver {@code Subscribe} 完整快照推送，按服务缓存最新实例列表并分发给 RaceRPC 的
 *       {@link NotifyListener}；</li>
 *   <li>本地兜底：{@link #list(String)} 在注册中心不可用时返回最近一次成功快照（含订阅推送更新的快照）；</li>
 *   <li>健康过滤：消费快照时过滤 {@code enabled=false} 与 {@code health=UNHEALTHY} 的实例。</li>
 * </ul>
 *
 * <p>关键映射约定（Provider 与 Consumer 必须一致）：</p>
 * <ul>
 *   <li>RaceRPC {@code serviceKey = group/interface:version} → Weaver
 *       {@code ServiceKey(namespace, group, serviceName)}：group 段提升为 Weaver 一等
 *       {@code ServiceKey.group} 字段（必填非空，不做缺省填充），{@code serviceName = interface:version}
 *       中的剩余 {@code /} 替换为 {@code .}（避免破坏管理 HTTP 路径分段）；</li>
 *   <li>cluster 属于实例属性：优先使用 {@link InstanceInfo#getCluster()}，未设置时回落到
 *       {@code rpc.registry.extra.cluster/clusterName} 配置（默认 {@code default}），写入 Weaver
 *       {@code InstanceRegistration.cluster} / CP 持久实例 spec.cluster；消费快照时原样回填到
 *       {@link InstanceInfo#setCluster(String)}；</li>
 *   <li>{@code transportType}（native/grpc）写入实例 metadata 的 {@code transportType} 键，同时写入
 *       Weaver {@code protocol} 字段，读取时优先从 metadata 还原；</li>
 *   <li>{@code weight}（double）写入 metadata 的 {@code rpc.weight} 键，读取时还原来供 RaceRPC 负载均衡使用。</li>
 * </ul>
 *
 * <p>注册模式由 {@link RegisterOptions} 决定（Spring Boot Provider 侧来自
 * {@code rpc.registry.consistencyLevel}）：</p>
 * <ul>
 *   <li>AP + ephemeral（默认）：会话临时实例，Provider 异常退出后由 Weaver 心跳超时自动摘除；</li>
 *   <li>CP 或 ephemeral=false：CP 持久实例，不随会话关闭自动删除；Provider 优雅停机时通过
 *       {@link #unregister(InstanceInfo)} 显式删除，进程异常退出需依赖 Weaver 主动探测或人工清理；</li>
 *   <li>CP 模式要求 Weaver Server 已启用 CP 控制面，否则返回 {@code UNSUPPORTED}。</li>
 * </ul>
 *
 * <p>线程安全：Registry 实现可能被 Provider/Consumer 多线程共享；内部缓存与订阅表使用并发容器，
 * SDK 客户端创建与关闭通过 {@code clientLock} 串行化。</p>
 */
public class WeaverRegistry implements Registry {

    private static final Logger log = LoggerFactory.getLogger(WeaverRegistry.class);

    /** 实例 metadata 中保存 RaceRPC 传输类型的键名（与 Nacos 适配器保持一致）。 */
    static final String META_TRANSPORT_TYPE = "transportType";
    /** 实例 metadata 中保存 RaceRPC 权重（double 字符串）的键名。 */
    static final String META_RPC_WEIGHT = "rpc.weight";
    /** 实例 metadata 中可选覆盖 CP 持久实例稳定标识的键名。 */
    static final String META_INSTANCE_ID = "rpc.instanceId";
    /** 缺省 Weaver namespace。 */
    static final String DEFAULT_NAMESPACE = "default";
    /** 缺省 Weaver cluster。 */
    static final String DEFAULT_CLUSTER = "default";
    /** 缺省客户端标识。 */
    static final String DEFAULT_CLIENT_ID = "racerpc-registry-weaver";
    /** 缺省权重。 */
    static final double DEFAULT_WEIGHT = 1.0d;
    /** 缺省单次 RPC 超时（毫秒）。 */
    static final long DEFAULT_RPC_TIMEOUT_MS = 5000L;

    /** Weaver namespace。 */
    private final String namespace;
    /** Weaver cluster。 */
    private final String cluster;
    /** Weaver Java SDK 客户端。 */
    private final WeaverClient client;
    /** 客户端启动/关闭保护锁。 */
    private final Object clientLock = new Object();
    /** RaceRPC serviceKey → 最近一次成功实例快照（list 直查失败回退与订阅推送共享的本地缓存）。 */
    private final ConcurrentMap<String, List<InstanceInfo>> cache = new ConcurrentHashMap<String, List<InstanceInfo>>();
    /** RaceRPC serviceKey → 共享订阅条目。 */
    private final ConcurrentMap<String, ServiceEntry> subscriptions = new ConcurrentHashMap<String, ServiceEntry>();
    /** 已注册实例模式跟踪：serviceKey|host:port → true=CP 持久实例，false=AP 临时实例。 */
    private final ConcurrentMap<String, Boolean> registrationModes = new ConcurrentHashMap<String, Boolean>();
    /** 是否已关闭。 */
    private volatile boolean closed;

    /**
     * 根据 RaceRPC RegistryConfig 创建适配器。
     *
     * @param config 注册中心配置，address 必填（Weaver gRPC 地址列表）
     * @throws RegistryException 地址为空或 SDK 选项非法时
     */
    public WeaverRegistry(RegistryConfig config) {
        if (config == null) {
            throw new RegistryException("weaver registry config is required");
        }
        List<String> endpoints = parseEndpoints(config.getAddress());
        Map<String, String> extra = config.getExtra() == null
                ? Collections.<String, String>emptyMap() : config.getExtra();
        String ns = trimToNull(config.getNamespace());
        this.namespace = ns == null ? DEFAULT_NAMESPACE : ns;
        String clusterValue = firstNonBlank(extra.get("cluster"), extra.get("clusterName"));
        this.cluster = clusterValue == null ? DEFAULT_CLUSTER : clusterValue;
        String clientId = firstNonBlank(extra.get("clientId"));
        if (clientId == null) {
            clientId = DEFAULT_CLIENT_ID;
        }
        long rpcTimeoutMs = parsePositiveLong(extra, "rpcTimeoutMs", "timeoutMs", DEFAULT_RPC_TIMEOUT_MS);
        try {
            SdkOptions options = SdkOptions.builder()
                    .endpoints(endpoints)
                    .clientId(clientId)
                    .rpcTimeoutMs(rpcTimeoutMs)
                    .build();
            this.client = new WeaverClient(options);
        } catch (RuntimeException e) {
            throw failure("initialize", e);
        }
    }

    /** {@inheritDoc} */
    @Override
    public void register(InstanceInfo instance, RegisterOptions opts) throws RegistryException {
        if (closed) {
            throw new RegistryException("weaver registry is closed");
        }
        if (instance == null) {
            throw new RegistryException("instance is required");
        }
        final boolean persistent = opts != null
                && (!opts.isEphemeral() || opts.getConsistencyLevel() == ConsistencyLevel.CP);
        final String modeKey;
        try {
            modeKey = registrationKey(instance);
        } catch (IllegalArgumentException invalid) {
            throw new RegistryException(invalid.getMessage(), invalid);
        }
        // 先记录模式再发起网络写入：CP 写可能已在服务端提交但客户端等待 ACK 超时；
        // Provider 启动失败回滚 close() 时 unregister 仍能按 CP 持久实例执行删除。
        registrationModes.put(modeKey, persistent);
        if (persistent) {
            registerPersistent(instance);
        } else {
            registerEphemeral(instance);
        }
        // 实例集合已变化：失效无订阅缓存的旧列表，下一次 list 将重新拉取；订阅活跃时由推送刷新。
        cache.remove(instance.getServiceKey());
    }

    /** AP 临时实例注册：OpenSession 会话注册帧，进程失联后由 Weaver 心跳超时自动摘除。 */
    private void registerEphemeral(InstanceInfo instance) {
        InstanceRegistration registration;
        try {
            registration = toRegistration(namespace, cluster, instance);
        } catch (IllegalArgumentException invalid) {
            throw new RegistryException(invalid.getMessage(), invalid);
        }
        ensureStarted();
        List<InstanceAck> acks;
        try {
            acks = client.register(Collections.singletonList(registration));
        } catch (RuntimeException e) {
            throw failure("register", e);
        }
        if (acks == null || acks.isEmpty() || !acks.get(0).getAccepted()) {
            InstanceAck ack = acks == null || acks.isEmpty() ? null : acks.get(0);
            String code = ack == null ? "UNKNOWN" : String.valueOf(ack.getCode());
            String message = ack == null ? "empty register ack" : ack.getMessage();
            throw new RegistryException("weaver register rejected: code=" + code + " message=" + message);
        }
    }

    /** CP 持久实例注册：通过 CP 控制面写入持久实例，不随会话关闭自动摘除。 */
    private void registerPersistent(InstanceInfo instance) {
        PersistentInstanceRegistration registration;
        try {
            registration = toPersistentRegistration(namespace, cluster, instance);
        } catch (IllegalArgumentException invalid) {
            throw new RegistryException(invalid.getMessage(), invalid);
        }
        ensureStarted();
        try {
            client.putPersistentInstance(registration);
        } catch (RuntimeException e) {
            throw failure("register persistent", e);
        }
    }

    /** {@inheritDoc} */
    @Override
    public void unregister(InstanceInfo instance) throws RegistryException {
        if (closed) {
            throw new RegistryException("weaver registry is closed");
        }
        if (instance == null) {
            throw new RegistryException("instance is required");
        }
        final String modeKey;
        try {
            modeKey = registrationKey(instance);
        } catch (IllegalArgumentException invalid) {
            throw new RegistryException(invalid.getMessage(), invalid);
        }
        final boolean persistent = Boolean.TRUE.equals(registrationModes.get(modeKey));
        ensureStarted();
        if (persistent) {
            final ServiceKey weaverKey;
            final String host;
            final int port;
            try {
                weaverKey = toWeaverServiceKey(namespace, instance.getServiceKey());
                host = validateHost(instance.getHost());
                port = validatePort(instance.getPort());
            } catch (IllegalArgumentException invalid) {
                throw new RegistryException(invalid.getMessage(), invalid);
            }
            try {
                client.deletePersistentInstance(weaverKey, host, port);
            } catch (RuntimeException e) {
                throw failure("unregister persistent", e);
            }
            registrationModes.remove(modeKey);
            cache.remove(instance.getServiceKey());
            return;
        }
        final InstanceKey key;
        try {
            key = toInstanceKey(namespace, instance);
        } catch (IllegalArgumentException invalid) {
            throw new RegistryException(invalid.getMessage(), invalid);
        }
        List<InstanceAck> acks;
        try {
            acks = client.deregister(Collections.singletonList(key));
        } catch (RuntimeException e) {
            throw failure("unregister", e);
        }
        if (acks == null || acks.isEmpty() || !acks.get(0).getAccepted()) {
            InstanceAck ack = acks == null || acks.isEmpty() ? null : acks.get(0);
            String code = ack == null ? "UNKNOWN" : String.valueOf(ack.getCode());
            String message = ack == null ? "empty deregister ack" : ack.getMessage();
            throw new RegistryException("weaver unregister rejected: code=" + code + " message=" + message);
        }
        registrationModes.remove(modeKey);
        cache.remove(instance.getServiceKey());
    }

    /** {@inheritDoc} */
    @Override
    public void subscribe(String serviceKey, SubscribeOptions opts, NotifyListener listener) throws RegistryException {
        if (closed) {
            throw new RegistryException("weaver registry is closed");
        }
        if (listener == null) {
            throw new RegistryException("listener is required");
        }
        if (serviceKey == null || serviceKey.trim().isEmpty()) {
            throw new RegistryException("serviceKey is required");
        }
        ensureStarted();
        final ServiceKey weaverKey = toWeaverServiceKey(namespace, serviceKey);
        ServiceEntry entry = subscriptions.get(serviceKey);
        if (entry == null) {
            ServiceEntry created = new ServiceEntry(serviceKey, weaverKey);
            ServiceEntry raced = subscriptions.putIfAbsent(serviceKey, created);
            entry = raced == null ? created : raced;
        }
        boolean startSdkSubscription = false;
        synchronized (entry) {
            if (!entry.listeners.contains(listener)) {
                entry.listeners.add(listener);
            }
            if (!entry.started) {
                entry.started = true;
                startSdkSubscription = true;
            }
        }
        if (startSdkSubscription) {
            try {
                final ServiceEntry target = entry;
                SubscriptionHandle handle = client.subscribe(weaverKey, new ServiceViewListener() {
                    @Override
                    public void onServiceView(ServiceViewSnapshot snapshot) {
                        handleSnapshot(target, snapshot);
                    }
                });
                synchronized (entry) {
                    entry.handle = handle;
                }
            } catch (RuntimeException e) {
                synchronized (entry) {
                    entry.started = false;
                    entry.listeners.remove(listener);
                }
                if (entry.listeners.isEmpty()) {
                    subscriptions.remove(serviceKey, entry);
                }
                throw failure("subscribe", e);
            }
        }
        // 已有缓存（例如重复订阅或订阅前 list 过）时立即向新监听器交付当前快照。
        List<InstanceInfo> cached = cache.get(serviceKey);
        if (cached != null) {
            notifyListener(listener, serviceKey, cached);
        }
    }

    /** {@inheritDoc} */
    @Override
    public void unsubscribe(String serviceKey) {
        if (serviceKey == null) {
            return;
        }
        ServiceEntry entry = subscriptions.remove(serviceKey);
        if (entry != null) {
            closeEntry(entry);
        }
    }

    /** {@inheritDoc} */
    @Override
    public void unsubscribe(String serviceKey, NotifyListener listener) {
        if (serviceKey == null || listener == null) {
            return;
        }
        ServiceEntry entry = subscriptions.get(serviceKey);
        if (entry == null) {
            return;
        }
        boolean shouldClose = false;
        synchronized (entry) {
            entry.listeners.remove(listener);
            if (entry.listeners.isEmpty()) {
                shouldClose = true;
                subscriptions.remove(serviceKey, entry);
            }
        }
        if (shouldClose) {
            closeEntry(entry);
        }
    }

    /**
     * 查询服务实例列表。
     *
     * <p>与 Nacos/ZooKeeper/Consul 适配器保持一致：每次 {@code list} 都直查 Weaver 最新完整快照并刷新本地缓存；
     * 仅当 Weaver 不可用或调用失败时回退最近一次成功快照，无缓存时返回空列表（不向上抛出异常中断调用方）。
     * 订阅活跃时会话推送也会刷新同一份缓存，因此订阅模式下的调用方通常由 {@code RegistryDiscovery} 直接读
     * 订阅快照，不依赖本方法。</p>
     */
    @Override
    public List<InstanceInfo> list(String serviceKey) {
        if (serviceKey == null || serviceKey.trim().isEmpty()) {
            return Collections.emptyList();
        }
        if (closed) {
            return cachedSnapshot(serviceKey);
        }
        try {
            ensureStarted();
            ServiceViewSnapshot snapshot = client.fetchServiceSnapshot(toWeaverServiceKey(namespace, serviceKey));
            List<InstanceInfo> fetched = Collections.unmodifiableList(
                    new ArrayList<InstanceInfo>(toInstanceInfos(serviceKey, snapshot.instances())));
            cache.put(serviceKey, fetched);
            return new ArrayList<InstanceInfo>(fetched);
        } catch (RuntimeException e) {
            // 注册中心不可用时必须返回最近一次成功快照（无缓存时返回空列表），不能抛出异常中断调用方。
            log.warn("weaver list failed for {}, fallback to cache: {}", serviceKey, e.getMessage());
            return cachedSnapshot(serviceKey);
        }
    }

    /** 返回本地缓存快照的防御性拷贝；无缓存时返回空列表。 */
    private List<InstanceInfo> cachedSnapshot(String serviceKey) {
        List<InstanceInfo> cached = cache.get(serviceKey);
        return cached == null ? Collections.emptyList() : new ArrayList<InstanceInfo>(cached);
    }

    /** {@inheritDoc} */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        for (ServiceEntry entry : subscriptions.values()) {
            closeEntry(entry);
        }
        subscriptions.clear();
        cache.clear();
        registrationModes.clear();
        try {
            client.close();
        } catch (RuntimeException e) {
            log.warn("close weaver client failed: {}", e.getMessage());
        }
    }

    /**
     * 确保 SDK 客户端已启动并尝试建立会话。
     *
     * <p>SDK {@code start()} 在首次连接全部失败时会重置启动标记并抛出异常，后续重试可再次调用；
     * 已经启动但处于重连窗口时 {@code start()} 为幂等空操作，随后仍未就绪则抛出明确异常。</p>
     */
    private void ensureStarted() {
        if (closed) {
            throw new RegistryException("weaver registry is closed");
        }
        if (client.isReady()) {
            return;
        }
        synchronized (clientLock) {
            if (closed) {
                throw new RegistryException("weaver registry is closed");
            }
            if (client.isReady()) {
                return;
            }
            try {
                client.start();
            } catch (RuntimeException e) {
                throw failure("connect", e);
            }
            if (!client.isReady()) {
                throw new RegistryException("weaver session is not ready");
            }
        }
    }

    /** 处理 Weaver 订阅快照：更新本地缓存并向 RaceRPC 监听器扇出。 */
    private void handleSnapshot(ServiceEntry entry, ServiceViewSnapshot snapshot) {
        if (snapshot == null) {
            return;
        }
        List<InstanceInfo> instances;
        try {
            instances = Collections.unmodifiableList(
                    new ArrayList<InstanceInfo>(toInstanceInfos(entry.serviceKey, snapshot.instances())));
        } catch (RuntimeException e) {
            log.warn("weaver snapshot mapping failed for {}: {}", entry.serviceKey, e.getMessage());
            return;
        }
        cache.put(entry.serviceKey, instances);
        List<NotifyListener> listeners;
        synchronized (entry) {
            listeners = new ArrayList<NotifyListener>(entry.listeners);
        }
        for (NotifyListener listener : listeners) {
            notifyListener(listener, entry.serviceKey, instances);
        }
    }

    /** 单个监听器异常隔离，避免影响其它监听器。 */
    private static void notifyListener(NotifyListener listener, String serviceKey, List<InstanceInfo> instances) {
        try {
            listener.notify(serviceKey, instances);
        } catch (RuntimeException e) {
            log.warn("racerpc registry listener failed for {}: {}", serviceKey, e.getMessage());
        }
    }

    /** 关闭单个服务订阅条目并取消 SDK 订阅句柄。 */
    private void closeEntry(ServiceEntry entry) {
        SubscriptionHandle handle;
        synchronized (entry) {
            handle = entry.handle;
            entry.handle = null;
            entry.started = false;
            entry.listeners.clear();
        }
        if (handle != null) {
            try {
                handle.unsubscribe();
            } catch (RuntimeException e) {
                log.warn("weaver unsubscribe failed for {}: {}", entry.serviceKey, e.getMessage());
            }
        }
    }

    /**
     * RaceRPC serviceKey → Weaver ServiceKey。
     *
     * <p>将 {@code /} 替换为 {@code .}，保证 serviceName 不含路径分隔符（管理 HTTP 路由按 / 分段），
     * 例如 {@code racerpc-it/com.meepio.EchoService:1.0.0} → {@code racerpc-it.com.meepio.EchoService:1.0.0}。</p>
     */
    static ServiceKey toWeaverServiceKey(String namespace, String raceServiceKey) {
        String trimmed = trimToNull(raceServiceKey);
        if (trimmed == null) {
            throw new IllegalArgumentException("serviceKey must not be empty");
        }
        // RaceRPC serviceKey 必须为 group/interface:version；首段作为 Weaver 一等 group（必填非空），
        // 剩余部分作为 serviceName（'/' -> '.' 避免管理 HTTP 路径分段冲突）。
        int slash = trimmed.indexOf('/');
        if (slash <= 0 || slash == trimmed.length() - 1) {
            throw new IllegalArgumentException("serviceKey must be formatted as group/interface:version");
        }
        String group = trimmed.substring(0, slash);
        String servicePart = trimmed.substring(slash + 1);
        if (group.trim().isEmpty() || servicePart.trim().isEmpty()) {
            throw new IllegalArgumentException("serviceKey group and service name must not be empty");
        }
        String serviceName = servicePart.replace('/', '.');
        return ServiceKey.newBuilder()
                .setNamespace(namespace)
                .setGroup(group)
                .setServiceName(serviceName)
                .build();
    }

    /** 构造 Weaver 实例键（用于注销与心跳）。 */
    static InstanceKey toInstanceKey(String namespace, InstanceInfo instance) {
        if (instance == null) {
            throw new IllegalArgumentException("instance is required");
        }
        return InstanceKey.newBuilder()
                .setServiceKey(toWeaverServiceKey(namespace, instance.getServiceKey()))
                .setHost(validateHost(instance.getHost()))
                .setPort(validatePort(instance.getPort()))
                .build();
    }

    /** 构造 Weaver 临时实例注册载荷（metadata 携带 transportType 与权重，cluster 写入实例属性）。 */
    static InstanceRegistration toRegistration(String namespace, String defaultCluster, InstanceInfo instance) {
        if (instance == null) {
            throw new IllegalArgumentException("instance is required");
        }
        String host = validateHost(instance.getHost());
        int port = validatePort(instance.getPort());
        String transport = trimToNull(instance.getTransportType());
        return InstanceRegistration.newBuilder()
                .setServiceKey(toWeaverServiceKey(namespace, instance.getServiceKey()))
                .setHost(host)
                .setPort(port)
                .setCluster(resolveCluster(defaultCluster, instance))
                .setProtocol(transport == null ? "" : transport)
                .putAllMetadata(buildMetadata(instance, transport))
                .build();
    }

    /**
     * 构造 Weaver CP 持久实例注册请求。
     *
     * <p>字段映射：</p>
     * <ul>
     *   <li>{@code transportType} → CP {@code protocol} 与 metadata {@code transportType}；</li>
     *   <li>{@code weight}（double）→ metadata {@code rpc.weight} 保留完整精度；CP spec 权重为整数，
     *       正数按四舍五入取整且至少为 1，非正/非法权重回落 0（表示使用 Weaver 服务策略默认权重）；</li>
     *   <li>{@code instanceId} 优先取 metadata {@code rpc.instanceId}，否则使用 {@code host:port}。</li>
     * </ul>
     */
    static PersistentInstanceRegistration toPersistentRegistration(String namespace, String defaultCluster,
                                                                   InstanceInfo instance) {
        if (instance == null) {
            throw new IllegalArgumentException("instance is required");
        }
        String host = validateHost(instance.getHost());
        int port = validatePort(instance.getPort());
        String transport = trimToNull(instance.getTransportType());
        Map<String, String> metadata = buildMetadata(instance, transport);
        String instanceId = firstNonBlank(metadata.get(META_INSTANCE_ID), host + ":" + port);
        return PersistentInstanceRegistration.builder()
                .serviceKey(toWeaverServiceKey(namespace, instance.getServiceKey()))
                .host(host)
                .port(port)
                .cluster(resolveCluster(defaultCluster, instance))
                .instanceId(instanceId)
                .enabled(true)
                .weight(toCpWeight(normalizeWeight(instance.getWeight())))
                .metadata(metadata)
                .protocol(transport == null ? "" : transport)
                .build();
    }

    /** 共享 metadata 构造：复制业务 metadata，写入 transportType 与 rpc.weight。 */
    private static Map<String, String> buildMetadata(InstanceInfo instance, String transport) {
        Map<String, String> metadata = new LinkedHashMap<String, String>();
        if (instance.getMetadata() != null) {
            for (Map.Entry<String, String> entry : instance.getMetadata().entrySet()) {
                if (entry.getKey() != null) {
                    metadata.put(entry.getKey(), entry.getValue() == null ? "" : entry.getValue());
                }
            }
        }
        if (transport != null) {
            metadata.put(META_TRANSPORT_TYPE, transport);
        }
        metadata.put(META_RPC_WEIGHT, Double.toString(normalizeWeight(instance.getWeight())));
        return metadata;
    }

    /**
     * RaceRPC 权重（double）→ Weaver CP 整数权重。
     *
     * <p>Weaver CP 权重为非负整数，0 表示“使用服务策略默认权重”。RaceRPC 小数权重通过 metadata
     * {@code rpc.weight} 完整保留（RaceRPC Consumer 优先读取），这里仅提供兼容 Weaver 其他消费者的整数近似值。</p>
     */
    static int toCpWeight(double weight) {
        if (Double.isNaN(weight) || Double.isInfinite(weight) || weight <= 0d) {
            return 0;
        }
        long rounded = Math.round(weight);
        if (rounded < 1L) {
            return 1;
        }
        if (rounded > Integer.MAX_VALUE) {
            return Integer.MAX_VALUE;
        }
        return (int) rounded;
    }

    /** 计算注册模式跟踪键：serviceKey|host:port（与协议无关，同一端点只保留一种模式）。 */
    private static String registrationKey(InstanceInfo instance) {
        String serviceKey = trimToNull(instance.getServiceKey());
        if (serviceKey == null) {
            throw new IllegalArgumentException("instance serviceKey must not be empty");
        }
        return serviceKey + "|" + validateHost(instance.getHost()) + ":" + validatePort(instance.getPort());
    }

    /**
     * Weaver 客户端视图实例 → RaceRPC InstanceInfo 列表。
     *
     * <p>过滤规则：跳过 {@code enabled=false} 与 {@code health=UNHEALTHY}；无健康 overlay 时 Weaver 默认
     * HEALTHY，是否真实探活取决于 Weaver 主动探测开关。</p>
     */
    static List<InstanceInfo> toInstanceInfos(String raceServiceKey, List<InstanceView> views) {
        List<InstanceInfo> result = new ArrayList<InstanceInfo>();
        if (views == null) {
            return result;
        }
        for (InstanceView view : views) {
            if (view == null || !view.getEnabled() || view.getHealth() == HealthStatus.UNHEALTHY) {
                continue;
            }
            InstanceKey key = view.getKey();
            if (key == null || key.getHost().trim().isEmpty() || key.getPort() <= 0) {
                continue;
            }
            Map<String, String> metadata = new LinkedHashMap<String, String>(view.getMetadataMap());
            String transport = trimToNull(metadata.get(META_TRANSPORT_TYPE));
            if (transport == null) {
                transport = trimToNull(view.getProtocol());
            }
            if (transport == null) {
                transport = "native";
            }
            double weight = resolveWeight(metadata.get(META_RPC_WEIGHT), view.getWeight());
            InstanceInfo info = new InstanceInfo()
                    .setServiceKey(raceServiceKey)
                    .setHost(key.getHost().trim())
                    .setPort(key.getPort())
                    .setCluster(view.getCluster())
                    .setTransportType(transport)
                    .setWeight(weight)
                    .setMetadata(metadata);
            result.add(info);
        }
        return result;
    }

    /** 解析 metadata 中的权重；非法或缺失时使用 Weaver 视图权重（非正数回落默认 1.0）。 */
    private static double resolveWeight(String metadataWeight, int viewWeight) {
        if (metadataWeight != null) {
            try {
                double parsed = Double.parseDouble(metadataWeight.trim());
                if (!Double.isNaN(parsed) && !Double.isInfinite(parsed)) {
                    return parsed;
                }
            } catch (NumberFormatException ignored) {
                // 非法 metadata 权重静默回落 Weaver 视图权重。
            }
        }
        return viewWeight > 0 ? (double) viewWeight : DEFAULT_WEIGHT;
    }

    /** 非法权重归一化为默认 1.0（允许 0/负数由 RaceRPC 负载均衡自行处理）。 */
    private static double normalizeWeight(double weight) {
        if (Double.isNaN(weight) || Double.isInfinite(weight)) {
            return DEFAULT_WEIGHT;
        }
        return weight;
    }

    /** 校验实例主机非空。 */
    private static String validateHost(String host) {
        String trimmed = trimToNull(host);
        if (trimmed == null) {
            throw new IllegalArgumentException("instance host must not be empty");
        }
        return trimmed;
    }

    /** 解析实例所属集群：实例显式 cluster 优先，否则使用注册中心配置的默认 cluster（非空）。 */
    private static String resolveCluster(String defaultCluster, InstanceInfo instance) {
        String explicit = trimToNull(instance.getCluster());
        if (explicit != null) {
            return explicit;
        }
        String fallback = trimToNull(defaultCluster);
        return fallback == null ? DEFAULT_CLUSTER : fallback;
    }

    /** 校验实例端口范围 1..65535（Weaver 不接受 0 端口注册）。 */
    private static int validatePort(int port) {
        if (port <= 0 || port > 65535) {
            throw new IllegalArgumentException("instance port must be between 1 and 65535: " + port);
        }
        return port;
    }

    /** 解析逗号分隔的 Weaver gRPC 地址列表。 */
    private static List<String> parseEndpoints(String address) {
        if (address == null || address.trim().isEmpty()) {
            throw new RegistryException("weaver registry address is required (comma separated host:port list)");
        }
        List<String> endpoints = new ArrayList<String>();
        for (String part : address.split(",")) {
            String trimmed = trimToNull(part);
            if (trimmed != null) {
                endpoints.add(trimmed);
            }
        }
        if (endpoints.isEmpty()) {
            throw new RegistryException("weaver registry address must contain at least one endpoint");
        }
        return endpoints;
    }

    /** 读取可选正整数配置，缺失使用默认值，非法抛 RegistryException。 */
    private static long parsePositiveLong(Map<String, String> extra, String firstKey, String secondKey, long defaultValue) {
        String raw = firstNonBlank(extra.get(firstKey), extra.get(secondKey));
        if (raw == null) {
            return defaultValue;
        }
        try {
            long value = Long.parseLong(raw);
            if (value <= 0L) {
                throw new RegistryException("weaver registry " + firstKey + " must be positive: " + raw);
            }
            return value;
        } catch (NumberFormatException e) {
            throw new RegistryException("invalid weaver registry " + firstKey + ": " + raw, e);
        }
    }

    private static String firstNonBlank(String... values) {
        if (values == null) {
            return null;
        }
        for (String value : values) {
            String trimmed = trimToNull(value);
            if (trimmed != null) {
                return trimmed;
            }
        }
        return null;
    }

    private static String trimToNull(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    /** 统一包装 Weaver SDK 异常为 RaceRPC RegistryException，保留原始 cause 与错误消息。 */
    private static RegistryException failure(String action, RuntimeException error) {
        String message = error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage();
        return new RegistryException("weaver " + action + " failed: " + message, error);
    }

    /** 单服务共享订阅条目：一个 Weaver 订阅扇出到多个 RaceRPC 监听器。 */
    private static final class ServiceEntry {
        /** RaceRPC 原始服务键。 */
        private final String serviceKey;
        /** 映射后的 Weaver 服务键。 */
        @SuppressWarnings("unused")
        private final ServiceKey weaverKey;
        /** 本地监听器列表（读多写少）。 */
        private final CopyOnWriteArrayList<NotifyListener> listeners = new CopyOnWriteArrayList<NotifyListener>();
        /** SDK 订阅句柄；仅由同步块读写。 */
        private SubscriptionHandle handle;
        /** 是否已发起 SDK 订阅；仅由同步块读写。 */
        private boolean started;

        private ServiceEntry(String serviceKey, ServiceKey weaverKey) {
            this.serviceKey = serviceKey;
            this.weaverKey = weaverKey;
        }
    }
}
