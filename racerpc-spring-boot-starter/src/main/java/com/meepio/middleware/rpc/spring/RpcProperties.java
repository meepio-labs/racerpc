package com.meepio.middleware.rpc.spring;

import com.meepio.middleware.rpc.protocol.ConsistencyLevel;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.protocol.CompressionConfig;
import com.meepio.middleware.rpc.core.RpcServer;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.governance.consumer.ConsumerRule;
import com.meepio.middleware.rpc.transport.TransportServer;
import com.meepio.middleware.rpc.transport.nativec.NativeTransportFactory;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * RPC 配置属性，前缀 rpc。
 */
@ConfigurationProperties(prefix = "rpc")
public class RpcProperties {

    private ProviderProps provider = new ProviderProps();
    public ProviderProps getProvider() { return provider; }
    public void setProvider(ProviderProps provider) { this.provider = provider; }

    public static class ProviderProps {
        private Map<String, Integer> listeners = new java.util.LinkedHashMap<>();
        private List<ServiceExposure> services = new ArrayList<>();
        public List<ServiceExposure> getServices() { return services; }
        public void setServices(List<ServiceExposure> services) { this.services = services; }
        public Map<String, Integer> getListeners() { return listeners; }
        public void setListeners(Map<String, Integer> listeners) { this.listeners = listeners; }
    }

    public static class ServiceExposure {
        private String serviceKey;
        private Set<String> protocols = new java.util.LinkedHashSet<>();
        private Map<String, Map<String, String>> contracts = new java.util.LinkedHashMap<>();
        public String getServiceKey() { return serviceKey; }
        public void setServiceKey(String serviceKey) { this.serviceKey = serviceKey; }
        public Set<String> getProtocols() { return protocols; }
        public void setProtocols(Set<String> protocols) { this.protocols = protocols; }
        public Map<String, Map<String, String>> getContracts() { return contracts; }
        public void setContracts(Map<String, Map<String, String>> contracts) { this.contracts = contracts; }
    }

    private AppProps application = new AppProps();
    private TransportProps transport = new TransportProps();
    private RegistryProps registry = new RegistryProps();
    private ConfigProps config = new ConfigProps();
    private GovernanceProps governance = new GovernanceProps();
    private TraceProps trace = new TraceProps();
    private SerializeProps serialize = new SerializeProps();
    private SecurityProps security = new SecurityProps();
    private ReadinessProps readiness = new ReadinessProps();
    private ClientProps client = new ClientProps();
    private ConsumerProps consumer = new ConsumerProps();

    public ClientProps getClient() { return client; }
    public void setClient(ClientProps client) { this.client = client; }
    public ConsumerProps getConsumer() { return consumer; }
    public void setConsumer(ConsumerProps consumer) { this.consumer = consumer; }

    public AppProps getApplication() { return application; }
    public void setApplication(AppProps application) { this.application = application; }

    public TransportProps getTransport() { return transport; }
    public void setTransport(TransportProps transport) { this.transport = transport; }

    public RegistryProps getRegistry() { return registry; }
    public void setRegistry(RegistryProps registry) { this.registry = registry; }

    public ConfigProps getConfig() { return config; }
    public void setConfig(ConfigProps config) { this.config = config; }

    public GovernanceProps getGovernance() { return governance; }
    public void setGovernance(GovernanceProps governance) { this.governance = governance; }

    public TraceProps getTrace() { return trace; }
    public void setTrace(TraceProps trace) { this.trace = trace; }

    public SerializeProps getSerialize() { return serialize; }
    public void setSerialize(SerializeProps serialize) { this.serialize = serialize; }

    public SecurityProps getSecurity() { return security; }
    public void setSecurity(SecurityProps security) { this.security = security; }

    public ReadinessProps getReadiness() { return readiness; }
    public void setReadiness(ReadinessProps readiness) { this.readiness = readiness; }

    /** 就绪探针配置。 */
    public static class ReadinessProps {
        /** 是否把 Provider 就绪状态注册为 Actuator HealthIndicator，需 actuator 在 classpath。 */
        private boolean enabled = true;
        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
    }

    /** Provider 认证准入的启动策略。 */
    public static class SecurityProps {
        /** 未配置 Authenticator 时是否启动失败。默认 false，只告警。 */
        private boolean requireAuth;
        /** 未配置 Authenticator 时是否打启动告警。默认 true。 */
        private boolean warnOnDisabled = true;
        public boolean isRequireAuth() { return requireAuth; }
        public void setRequireAuth(boolean requireAuth) { this.requireAuth = requireAuth; }
        public boolean isWarnOnDisabled() { return warnOnDisabled; }
        public void setWarnOnDisabled(boolean warnOnDisabled) { this.warnOnDisabled = warnOnDisabled; }
    }

    public static class AppProps {
        private String name;
        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
    }

    public static class TransportProps {
        private String type = "native";
        private int port = 18888;
        private int maxConnections = TransportServer.DEFAULT_MAX_CONNECTIONS;
        /** 客户端建连超时（毫秒），默认 2000。 */
        private long connectTimeoutMs = com.meepio.middleware.rpc.core.RpcClient.DEFAULT_CONNECT_TIMEOUT_MILLIS;
        private long heartbeatIntervalMillis = NativeTransportFactory.DEFAULT_HEARTBEAT_INTERVAL_MILLIS;
        private long heartbeatTimeoutMillis = NativeTransportFactory.DEFAULT_HEARTBEAT_TIMEOUT_MILLIS;
        private long streamWriteTimeoutMillis = RpcServer.DEFAULT_STREAM_WRITE_TIMEOUT_MILLIS;
        private long maxStreamPendingBytes = RpcServer.DEFAULT_MAX_STREAM_PENDING_BYTES;
        private int writeBufferLowWaterMark = 32 * 1024;
        private int writeBufferHighWaterMark = 64 * 1024;
        private TlsProps tls = new TlsProps();
        private CompressProps compress = new CompressProps();
        public CompressProps getCompress() { return compress; }
        public void setCompress(CompressProps compress) { this.compress = compress; }
        public TlsProps getTls() { return tls; }
        public void setTls(TlsProps tls) { this.tls = tls; }
        public long getConnectTimeoutMs() { return connectTimeoutMs; }
        public void setConnectTimeoutMs(long value) { this.connectTimeoutMs = value; }
        public long getHeartbeatIntervalMillis() { return heartbeatIntervalMillis; }
        public void setHeartbeatIntervalMillis(long value) { this.heartbeatIntervalMillis = value; }
        public long getHeartbeatTimeoutMillis() { return heartbeatTimeoutMillis; }
        public void setHeartbeatTimeoutMillis(long value) { this.heartbeatTimeoutMillis = value; }
        public long getStreamWriteTimeoutMillis() { return streamWriteTimeoutMillis; }
        public void setStreamWriteTimeoutMillis(long value) { this.streamWriteTimeoutMillis = value; }
        public long getMaxStreamPendingBytes() { return maxStreamPendingBytes; }
        public void setMaxStreamPendingBytes(long value) { this.maxStreamPendingBytes = value; }
        public int getWriteBufferLowWaterMark() { return writeBufferLowWaterMark; }
        public void setWriteBufferLowWaterMark(int value) { this.writeBufferLowWaterMark = value; }
        public int getWriteBufferHighWaterMark() { return writeBufferHighWaterMark; }
        public void setWriteBufferHighWaterMark(int value) { this.writeBufferHighWaterMark = value; }
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        public int getPort() { return port; }
        public void setPort(int port) { this.port = port; }
        public int getMaxConnections() { return maxConnections; }
        public void setMaxConnections(int maxConnections) { this.maxConnections = maxConnections; }
    }

    /** native RACE 正文压缩，type 取 none / gzip，min-bytes 以下的小正文保持明文。 */
    public static class CompressProps {
        private String type = "none";
        private int minBytes = CompressionConfig.DEFAULT_MIN_BYTES;
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        public int getMinBytes() { return minBytes; }
        public void setMinBytes(int minBytes) { this.minBytes = minBytes; }
    }

    /** native 传输的 TLS 配置，路径均为 PEM 文件。任意一项非空即开启 TLS。 */
    public static class TlsProps {
        private String certChain;
        private String privateKey;
        private String trustCert;
        private String serverName;
        private boolean requireClientAuth;
        private boolean insecureSkipVerify;
        public String getCertChain() { return certChain; }
        public void setCertChain(String certChain) { this.certChain = certChain; }
        public String getPrivateKey() { return privateKey; }
        public void setPrivateKey(String privateKey) { this.privateKey = privateKey; }
        public String getTrustCert() { return trustCert; }
        public void setTrustCert(String trustCert) { this.trustCert = trustCert; }
        public String getServerName() { return serverName; }
        public void setServerName(String serverName) { this.serverName = serverName; }
        public boolean isRequireClientAuth() { return requireClientAuth; }
        public void setRequireClientAuth(boolean requireClientAuth) { this.requireClientAuth = requireClientAuth; }
        public boolean isInsecureSkipVerify() { return insecureSkipVerify; }
        public void setInsecureSkipVerify(boolean insecureSkipVerify) { this.insecureSkipVerify = insecureSkipVerify; }
    }

    public static class RegistryProps {
        private String type = "static";
        private String address;
        private String namespace;
        private String username;
        private String password;
        public String getUsername() { return username; }
        public void setUsername(String username) { this.username = username; }
        public String getPassword() { return password; }
        public void setPassword(String password) { this.password = password; }
        /** 注册一致性级别配置：AP（默认，临时实例）或 CP（持久实例），大小写不敏感。 */
        private String consistencyLevel = "AP";
        private Map<String, String> extra;
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        public String getAddress() { return address; }
        public void setAddress(String address) { this.address = address; }
        public String getNamespace() { return namespace; }
        public void setNamespace(String namespace) { this.namespace = namespace; }
        public String getConsistencyLevel() { return consistencyLevel; }
        public void setConsistencyLevel(String s) { this.consistencyLevel = s; }
        public Map<String, String> getExtra() { return extra; }
        public void setExtra(Map<String, String> e) { extra = e; }

        /**
         * 解析注册一致性级别：空或空白按 AP 处理；大小写不敏感；非法值启动期 fail-fast。
         *
         * @return AP 或 CP
         * @throws IllegalArgumentException 配置值无法识别时
         */
        public ConsistencyLevel resolveConsistencyLevel() {
            String raw = consistencyLevel == null ? "" : consistencyLevel.trim();
            if (raw.isEmpty()) {
                return ConsistencyLevel.AP;
            }
            try {
                return ConsistencyLevel.valueOf(raw.toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Invalid rpc.registry.consistencyLevel: " + consistencyLevel
                        + " (supported: AP, CP)");
            }
        }

        /**
         * 构造 Provider 注册选项：CP 对应非临时持久实例，AP 对应临时实例。
         *
         * <p>每次调用返回新对象，避免注册中心适配器修改共享选项影响后续注册。</p>
         *
         * @return 新的注册选项
         */
        public RegisterOptions newRegisterOptions() {
            ConsistencyLevel level = resolveConsistencyLevel();
            return new RegisterOptions()
                    .setConsistencyLevel(level)
                    .setEphemeral(level != ConsistencyLevel.CP);
        }
    }

    public static class ConfigProps {
        private String type;
        private String address;
        private String namespace;
        private Map<String, String> extra;
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        public String getAddress() { return address; }
        public void setAddress(String address) { this.address = address; }
        public String getNamespace() { return namespace; }
        public void setNamespace(String namespace) { this.namespace = namespace; }
        public Map<String, String> getExtra() { return extra; }
        public void setExtra(Map<String, String> e) { this.extra = e; }
    }

    /** 客户端连接管理配置（rpc.client.*）。 */
    public static class ClientProps {
        /** 连接池上限；0 表示沿用 rpc.governance.client-max-connections。 */
        private int maxConnections = 0;
        /** 单连接 pending 上限；0 表示沿用 rpc.governance.client-max-pending-per-connection。 */
        private int maxPendingPerConnection = 0;
        private long reconnectBaseMs = com.meepio.middleware.rpc.core.RpcClient.DEFAULT_RECONNECT_BASE_MILLIS;
        private long reconnectMaxMs = com.meepio.middleware.rpc.core.RpcClient.DEFAULT_RECONNECT_MAX_MILLIS;
        private long reconnectJitterMs = com.meepio.middleware.rpc.core.RpcClient.DEFAULT_RECONNECT_JITTER_MILLIS;
        private long pendingWaitMs = 0L;
        private int waitQueueCapacity = com.meepio.middleware.rpc.core.RpcClient.DEFAULT_WAIT_QUEUE_CAPACITY;
        private long orphanGraceMs = com.meepio.middleware.rpc.core.RpcClient.DEFAULT_ORPHAN_GRACE_MILLIS;

        public int getMaxConnections() { return maxConnections; }
        public void setMaxConnections(int maxConnections) { this.maxConnections = maxConnections; }
        public int getMaxPendingPerConnection() { return maxPendingPerConnection; }
        public void setMaxPendingPerConnection(int maxPendingPerConnection) { this.maxPendingPerConnection = maxPendingPerConnection; }
        public long getReconnectBaseMs() { return reconnectBaseMs; }
        public void setReconnectBaseMs(long reconnectBaseMs) { this.reconnectBaseMs = reconnectBaseMs; }
        public long getReconnectMaxMs() { return reconnectMaxMs; }
        public void setReconnectMaxMs(long reconnectMaxMs) { this.reconnectMaxMs = reconnectMaxMs; }
        public long getReconnectJitterMs() { return reconnectJitterMs; }
        public void setReconnectJitterMs(long reconnectJitterMs) { this.reconnectJitterMs = reconnectJitterMs; }
        public long getPendingWaitMs() { return pendingWaitMs; }
        public void setPendingWaitMs(long pendingWaitMs) { this.pendingWaitMs = pendingWaitMs; }
        public int getWaitQueueCapacity() { return waitQueueCapacity; }
        public void setWaitQueueCapacity(int waitQueueCapacity) { this.waitQueueCapacity = waitQueueCapacity; }
        public long getOrphanGraceMs() { return orphanGraceMs; }
        public void setOrphanGraceMs(long orphanGraceMs) { this.orphanGraceMs = orphanGraceMs; }
    }

    /** 消费端配置（rpc.consumer.*）。 */
    public static class ConsumerProps {
        private WarmupProps warmup = new WarmupProps();
        public WarmupProps getWarmup() { return warmup; }
        public void setWarmup(WarmupProps warmup) { this.warmup = warmup; }
    }

    /** 启动预热配置（rpc.consumer.warmup.*）。 */
    public static class WarmupProps {
        private boolean enabled = true;
        private int concurrency = 8;
        private long timeoutMs = 3000L;
        private long jitterMs = 0L;
        private boolean healthGate = false;
        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public int getConcurrency() { return concurrency; }
        public void setConcurrency(int concurrency) { this.concurrency = concurrency; }
        public long getTimeoutMs() { return timeoutMs; }
        public void setTimeoutMs(long timeoutMs) { this.timeoutMs = timeoutMs; }
        public long getJitterMs() { return jitterMs; }
        public void setJitterMs(long jitterMs) { this.jitterMs = jitterMs; }
        public boolean isHealthGate() { return healthGate; }
        public void setHealthGate(boolean healthGate) { this.healthGate = healthGate; }
    }

    public static class GovernanceProps {
        private List<ConsumerRule> consumerRules = new ArrayList<>();
        public List<ConsumerRule> getConsumerRules() { return consumerRules; }
        public void setConsumerRules(List<ConsumerRule> rules) { this.consumerRules = rules; }

        private int clientMaxConnections = com.meepio.middleware.rpc.core.RpcClient.DEFAULT_MAX_CONNECTIONS;
        private int clientMaxPendingPerConnection = com.meepio.middleware.rpc.core.RpcClient.DEFAULT_MAX_PENDING_PER_CONNECTION;
        public int getClientMaxConnections() { return clientMaxConnections; }
        public void setClientMaxConnections(int max) { this.clientMaxConnections = max; }
        public int getClientMaxPendingPerConnection() { return clientMaxPendingPerConnection; }
        public void setClientMaxPendingPerConnection(int max) { this.clientMaxPendingPerConnection = max; }
        private int retry = 0;
        // 3s 覆盖多数同步接口，避免默认配置把正常慢查询判成超时。单接口需要更短
        // 或更长的预算时，用 @RpcReferenced(timeoutMillis=...) 或此处统一覆盖。
        private long timeoutMillis = 3000;
        private String cluster = "failfast";
        private String loadBalance = "random";
        private int maxInflight = com.meepio.middleware.rpc.core.RpcServer.DEFAULT_MAX_INFLIGHT;
        private int maxConnectionInflight = com.meepio.middleware.rpc.core.RpcServer.DEFAULT_CONNECTION_INFLIGHT;
        public int getMaxConnectionInflight() { return maxConnectionInflight; }
        public void setMaxConnectionInflight(int max) { this.maxConnectionInflight = max; }
        private int queueCapacity = com.meepio.middleware.rpc.core.RpcServer.DEFAULT_QUEUE_CAPACITY;
        private long handlerTimeoutMillis = com.meepio.middleware.rpc.core.RpcServer.DEFAULT_HANDLER_TIMEOUT_MS;
        private List<ServiceLimit> serviceLimits = new ArrayList<>();
        public int getMaxInflight() { return maxInflight; }
        public void setMaxInflight(int max) { this.maxInflight = max; }
        public int getQueueCapacity() { return queueCapacity; }
        public void setQueueCapacity(int capacity) { this.queueCapacity = capacity; }
        public long getHandlerTimeoutMillis() { return handlerTimeoutMillis; }
        public void setHandlerTimeoutMillis(long millis) { this.handlerTimeoutMillis = millis; }
        public List<ServiceLimit> getServiceLimits() { return serviceLimits; }
        public void setServiceLimits(List<ServiceLimit> limits) { this.serviceLimits = limits; }
        private List<MethodLimit> methodLimits = new ArrayList<>();
        public List<MethodLimit> getMethodLimits() { return methodLimits; }
        public void setMethodLimits(List<MethodLimit> methodLimits) { this.methodLimits = methodLimits; }
        public int getRetry() { return retry; }
        public void setRetry(int retry) { this.retry = retry; }
        public long getTimeoutMillis() { return timeoutMillis; }
        public void setTimeoutMillis(long v) { this.timeoutMillis = v; }
        public String getCluster() { return cluster; }
        public void setCluster(String c) { this.cluster = c; }
        public String getLoadBalance() { return loadBalance; }
        public void setLoadBalance(String l) { this.loadBalance = l; }
    }

    public static class ServiceLimit {
        private String serviceKey;
        private Integer maxInflight;
        private Long handlerTimeoutMillis;
        public String getServiceKey() { return serviceKey; }
        public void setServiceKey(String serviceKey) { this.serviceKey = serviceKey; }
        public int getMaxInflight() { return maxInflight == null ? 0 : maxInflight; }
        public void setMaxInflight(int maxInflight) { this.maxInflight = maxInflight; }
        public Long getHandlerTimeoutMillis() { return handlerTimeoutMillis; }
        public void setHandlerTimeoutMillis(Long millis) { this.handlerTimeoutMillis = millis; }

        void apply(com.meepio.middleware.rpc.core.RpcServer server, String method) {
            if (maxInflight == null && handlerTimeoutMillis == null) throw new IllegalArgumentException("empty service/method rule");
            if (maxInflight != null) {
                if (method == null) server.setServiceMaxInflight(serviceKey, maxInflight);
                else server.setMethodMaxInflight(serviceKey, method, maxInflight);
            }
            if (handlerTimeoutMillis != null) server.setHandlerTimeout(serviceKey, method, handlerTimeoutMillis);
        }
    }

    public static class MethodLimit extends ServiceLimit {
        private String method;
        public String getMethod() { return method; }
        public void setMethod(String method) { this.method = method; }
    }

    public static class TraceProps {
        private String type = "noop";
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
    }

    /**
     * 序列化配置。type 取值：HESSIAN2（默认，Java 内部高兼容）、PROTOBUF（跨语言互通）、JSON。
     */
    public static class SerializeProps {
        private String type = "HESSIAN2";
        /** 本实例作为 Provider 时接受的入站序列化格式。 */
        private Set<SerializeType> allowedTypes = EnumSet.allOf(SerializeType.class);
        public Set<SerializeType> getAllowedTypes() { return allowedTypes; }
        public void setAllowedTypes(Set<SerializeType> allowedTypes) { this.allowedTypes = allowedTypes; }
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
    }
}
