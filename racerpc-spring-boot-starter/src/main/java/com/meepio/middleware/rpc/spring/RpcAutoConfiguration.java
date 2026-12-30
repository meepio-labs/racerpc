package com.meepio.middleware.rpc.spring;

import com.meepio.middleware.rpc.cluster.ClusterInvoker;
import com.meepio.middleware.rpc.cluster.ConsistentHashLoadBalance;
import com.meepio.middleware.rpc.cluster.FailfastClusterInvoker;
import com.meepio.middleware.rpc.cluster.FailoverClusterInvoker;
import com.meepio.middleware.rpc.cluster.LoadBalance;
import com.meepio.middleware.rpc.cluster.LoadBalanceRegistry;
import com.meepio.middleware.rpc.cluster.LeastActiveLoadBalance;
import com.meepio.middleware.rpc.cluster.RandomLoadBalance;
import com.meepio.middleware.rpc.cluster.RoundRobinLoadBalance;
import com.meepio.middleware.rpc.core.ContextMapper;
import com.meepio.middleware.rpc.core.DefaultContextMapper;
import com.meepio.middleware.rpc.core.ReferFactory;
import com.meepio.middleware.rpc.core.RegistryDiscovery;
import com.meepio.middleware.rpc.core.RpcClient;
import com.meepio.middleware.rpc.core.RpcServer;
import com.meepio.middleware.rpc.core.UnaryAdmission;
import com.meepio.middleware.rpc.core.UnaryCallPolicy;
import com.meepio.middleware.rpc.governance.consumer.ConsumerGovernance;
import com.meepio.middleware.rpc.governance.consumer.RpcFallback;
import com.meepio.middleware.rpc.observation.MetricsRegistry;
import com.meepio.middleware.rpc.security.AccessPolicy;
import com.meepio.middleware.rpc.security.Authenticator;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ListableBeanFactory;
import com.meepio.middleware.rpc.core.UnaryInterceptor;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.protocol.CompressionConfig;
import com.meepio.middleware.rpc.extension.ExtensionLoader;
import com.meepio.middleware.rpc.registry.Registry;
import com.meepio.middleware.rpc.registry.RegistryFactory;
import com.meepio.middleware.rpc.registry.RegistryConfig;
import com.meepio.middleware.rpc.registry.StaticRegistry;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.transport.TransportFactory;
import com.meepio.middleware.rpc.transport.TransportServer;
import com.meepio.middleware.rpc.transport.nativec.NativeTransportFactory;
import com.meepio.middleware.rpc.transport.TlsSettings;
import com.meepio.middleware.rpc.observation.MetricsProvider;
import com.meepio.middleware.rpc.observation.PrometheusMetricsProvider;
import com.meepio.middleware.rpc.observation.NoopTraceProvider;
import com.meepio.middleware.rpc.observation.SkyWalkingTraceProvider;
import com.meepio.middleware.rpc.observation.TraceProvider;
import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.exporter.HTTPServer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.annotation.PreDestroy;

/**
 * RPC 自动装配。装配核心 Bean 并启动服务端。
 */
@Configuration
@EnableConfigurationProperties(RpcProperties.class)
public class RpcAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(RpcAutoConfiguration.class);

    @Autowired
    private RpcProperties props;

    @Bean
    @ConditionalOnMissingBean
    public SerializerFactory serializerFactory() {
        SerializerFactory sf = new SerializerFactory();
        SerializeType t = parseSerializeType(props.getSerialize().getType());
        if (t != null) {
            sf.setDefaultType(t);
        }
        return sf;
    }

    private SerializeType parseSerializeType(String s) {
        if (s == null || s.isEmpty()) return null;
        try {
            return SerializeType.valueOf(s.toUpperCase());
        } catch (IllegalArgumentException e) {
            log.warn("unknown rpc.serialize.type={}, fallback to HESSIAN2", s);
            return null;
        }
    }

    @Bean
    @ConditionalOnMissingBean
    public ContextMapper contextMapper() {
        return new DefaultContextMapper();
    }

    @Bean
    @ConditionalOnMissingBean
    public TransportFactory transportFactory() {
        TlsSettings tls = tlsSettings(props.getTransport().getTls());
        CompressionConfig compression = CompressionConfig.of(
                props.getTransport().getCompress().getType(),
                props.getTransport().getCompress().getMinBytes());
        NativeTransportFactory nativeFactory = new NativeTransportFactory(
                props.getTransport().getHeartbeatIntervalMillis(),
                props.getTransport().getHeartbeatTimeoutMillis(),
                tls, compression);
        nativeFactory.setConnectTimeoutMillis(props.getTransport().getConnectTimeoutMs());
        // 多协议监听器按扩展名解析 native 服务端。登记这个实例，使 native 无论是否为默认协议，
        // 其监听端口都使用同一份心跳与 TLS 配置。
        ExtensionLoader.get(TransportFactory.class).register("native", nativeFactory);
        String type = props.getTransport().getType();
        if ("native".equalsIgnoreCase(type) || type == null || type.isEmpty()) {
            return nativeFactory;
        }
        TransportFactory factory = ExtensionLoader.get(TransportFactory.class).getExtension(type);
        if (factory == null) throw new IllegalArgumentException("No transport adapter for rpc.transport.type=" + type);
        return factory.withTls(tls);
    }

    /**
     * rpc.transport.tls 同时作用于 provider 的所有监听端口与 consumer 的客户端连接。
     * 未配置任何一项时返回 {@link TlsSettings#disabled()}，保持明文。
     */
    static TlsSettings tlsSettings(RpcProperties.TlsProps tls) {
        if (tls == null) {
            return TlsSettings.disabled();
        }
        return TlsSettings.builder()
                .certChain(tls.getCertChain())
                .privateKey(tls.getPrivateKey())
                .trustCert(tls.getTrustCert())
                .serverName(tls.getServerName())
                .requireClientAuth(tls.isRequireClientAuth())
                .insecureSkipVerify(tls.isInsecureSkipVerify())
                .build();
    }

    @Bean
    @ConditionalOnMissingBean
    public Registry registry() {
        RpcProperties.RegistryProps settings = props.getRegistry();
        String type = settings.getType() == null ? "" : settings.getType().trim().toLowerCase(java.util.Locale.ROOT);
        if (type.isEmpty() || "static".equals(type)) {
            return new StaticRegistry();
        }
        RegistryFactory factory = ExtensionLoader.get(RegistryFactory.class).getExtension(type);
        if (factory == null) {
            throw new IllegalStateException("No RegistryFactory for rpc.registry.type=" + type
                    + ". Add the matching registry adapter: racerpc-registry-nacos, "
                    + "racerpc-registry-zookeeper or racerpc-registry-consul.");
        }
        String address = settings.getAddress();
        if (address == null || address.trim().isEmpty()) {
            throw new IllegalArgumentException("rpc.registry.address is required for rpc.registry.type=" + type);
        }
        RegistryConfig config = new RegistryConfig().setType(type).setAddress(address == null ? null : address.trim())
                .setNamespace(settings.getNamespace()).setUsername(settings.getUsername())
                .setPassword(settings.getPassword()).setExtra(settings.getExtra());
        return factory.create(config);
    }

    @Bean
    @ConditionalOnMissingBean
    public LoadBalance loadBalance() {
        return new RandomLoadBalance();
    }

    @Bean
    @ConditionalOnMissingBean
    public LoadBalanceRegistry loadBalanceRegistry(List<LoadBalance> loadBalances) {
        List<LoadBalance> implementations = new ArrayList<LoadBalance>(loadBalances);
        addBuiltInIfMissing(implementations, "roundrobin", new RoundRobinLoadBalance());
        addBuiltInIfMissing(implementations, "consistenthash", new ConsistentHashLoadBalance());
        addBuiltInIfMissing(implementations, "leastactive", new LeastActiveLoadBalance());
        return new LoadBalanceRegistry(implementations);
    }

    private static void addBuiltInIfMissing(List<LoadBalance> implementations, String type,
                                            LoadBalance builtIn) {
        for (LoadBalance loadBalance : implementations) {
            if (type.equalsIgnoreCase(loadBalance.type())) {
                return;
            }
        }
        implementations.add(builtIn);
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    public RegistryDiscovery registryDiscovery(Registry registry) {
        return new RegistryDiscovery(registry);
    }

    @Configuration
    @ConditionalOnProperty(prefix = "rpc.metrics", name = "enabled", havingValue = "true")
    public static class PrometheusConfiguration {
        @Bean
        @ConditionalOnMissingBean(MetricsProvider.class)
        public PrometheusMetricsProvider rpcMetricsProvider() {
            return new PrometheusMetricsProvider(new CollectorRegistry());
        }

        @Bean(destroyMethod = "close")
        @org.springframework.boot.autoconfigure.condition.ConditionalOnBean(PrometheusMetricsProvider.class)
        public HTTPServer rpcMetricsHttpServer(PrometheusMetricsProvider provider,
                                               @Value("${rpc.metrics.port:9464}") int port) {
            return provider.startHttpServer(port);
        }
    }

    /**
     * 就绪探针装配。actuator 不在 classpath 时整段跳过，轻量部署不受影响。
     * 需要在 management.endpoint.health.group.readiness.include 里加上 rpc，
     * 该指标才会出现在 /actuator/health/readiness。
     */
    @Configuration
    @ConditionalOnClass(name = "org.springframework.boot.actuate.health.HealthIndicator")
    @ConditionalOnProperty(prefix = "rpc.readiness", name = "enabled", havingValue = "true", matchIfMissing = true)
    public static class ReadinessConfiguration {
        @Bean
        @ConditionalOnMissingBean(RpcHealthIndicator.class)
        public RpcHealthIndicator rpcHealthIndicator(RpcServer server) {
            return new RpcHealthIndicator(server);
        }

        @Bean
        @ConditionalOnMissingBean(name = "rpcWarmupHealthIndicator")
        public RpcWarmupHealthIndicator rpcWarmupHealthIndicator(RpcWarmupStatus status, RpcProperties props) {
            return new RpcWarmupHealthIndicator(status, props.getConsumer().getWarmup().isHealthGate());
        }
    }

    @Bean
    public RpcClient rpcClient(TransportFactory transportFactory, SerializerFactory sf, ContextMapper cm,
                               ObjectProvider<MetricsProvider> metrics, ObjectProvider<UnaryInterceptor> interceptors) {
        RpcClient client = new RpcClient(transportFactory, sf, cm, sf.getDefaultType());
        int maxConnections = props.getClient().getMaxConnections() > 0
                ? props.getClient().getMaxConnections() : props.getGovernance().getClientMaxConnections();
        int maxPending = props.getClient().getMaxPendingPerConnection() > 0
                ? props.getClient().getMaxPendingPerConnection() : props.getGovernance().getClientMaxPendingPerConnection();
        client.setConnectionLimits(maxConnections, maxPending);
        client.setConnectTimeoutMillis(props.getTransport().getConnectTimeoutMs());
        client.setReconnectBackoff(props.getClient().getReconnectBaseMs(), props.getClient().getReconnectMaxMs(),
                props.getClient().getReconnectJitterMs());
        client.setPendingWaitPolicy(props.getClient().getPendingWaitMs(), props.getClient().getWaitQueueCapacity());
        client.setOrphanGraceMillis(props.getClient().getOrphanGraceMs());
        client.setStreamWriteTimeoutMillis(props.getTransport().getStreamWriteTimeoutMillis());
        client.setInterceptors(interceptors.orderedStream().collect(Collectors.toList()));
        metrics.ifAvailable(client::setMetricsProvider);
        return client;
    }

    /**
     * 链路追踪 SPI 装配。{@code rpc.trace.type} 支持 noop（默认）与 skywalking，
     * 其他值在启动阶段直接报错，避免配置写错后静默不采集。
     */
    @Bean
    @ConditionalOnMissingBean(TraceProvider.class)
    public TraceProvider rpcTraceProvider() {
        String configured = props.getTrace().getType();
        String type = configured == null ? null : configured.trim();
        if (type == null || type.isEmpty() || "noop".equalsIgnoreCase(type)) {
            return new NoopTraceProvider();
        }
        if ("skywalking".equalsIgnoreCase(type)) {
            return new SkyWalkingTraceProvider();
        }
        throw new IllegalArgumentException(
                "unsupported rpc.trace.type: " + type + " (supported: noop, skywalking)");
    }

    @Bean
    public RpcServer rpcServer(TransportFactory transportFactory, SerializerFactory sf, ContextMapper cm,
                               ObjectProvider<MetricsProvider> metrics, ObjectProvider<UnaryAdmission> admissions,
                               ObjectProvider<UnaryInterceptor> interceptors,
                               ObjectProvider<Authenticator> authenticator,
                               ObjectProvider<AccessPolicy> accessPolicy,
                               TraceProvider traceProvider) {
        TransportServer server = props.getProvider().getListeners().isEmpty()
                ? transportFactory.createServer(props.getTransport().getPort())
                : new ProtocolListeners(props.getProvider().getListeners(), transportFactory,
                        tlsSettings(props.getTransport().getTls()));
        server.setMaxConnections(props.getTransport().getMaxConnections());
        server.setWriteBufferWaterMark(props.getTransport().getWriteBufferLowWaterMark(),
                props.getTransport().getWriteBufferHighWaterMark());
        RpcProperties.GovernanceProps governance = props.getGovernance();
        RpcServer rpcServer = new RpcServer(server, sf, cm, props.getSerialize().getAllowedTypes(), governance.getQueueCapacity());
        rpcServer.setMaxConnectionInflight(governance.getMaxConnectionInflight());
        rpcServer.setMaxInflight(governance.getMaxInflight());
        rpcServer.setHandlerTimeout(governance.getHandlerTimeoutMillis());
        rpcServer.setStreamWriteTimeoutMillis(props.getTransport().getStreamWriteTimeoutMillis());
        rpcServer.setMaxStreamPendingBytes(props.getTransport().getMaxStreamPendingBytes());
        for (RpcProperties.ServiceLimit limit : governance.getServiceLimits()) limit.apply(rpcServer, null);
        for (RpcProperties.MethodLimit limit : governance.getMethodLimits()) {
            if (limit.getMethod() == null) throw new IllegalArgumentException("method-limits requires a method");
            limit.apply(rpcServer, limit.getMethod());
        }
        rpcServer.setAdmissions(admissions.orderedStream().collect(Collectors.toList()));
        rpcServer.setInterceptors(interceptors.orderedStream().collect(Collectors.toList()));
        authenticator.ifAvailable(rpcServer::setAuthenticator);
        accessPolicy.ifAvailable(rpcServer::setAccessPolicy);
        rpcServer.setRequireAuthentication(props.getSecurity().isRequireAuth());
        rpcServer.setWarnOnDisabledAuthentication(props.getSecurity().isWarnOnDisabled());
        metrics.ifAvailable(rpcServer::setMetricsProvider);
        rpcServer.setTraceProvider(traceProvider);
        return rpcServer;
    }

    @Bean
    @ConditionalOnMissingBean(UnaryCallPolicy.class)
    public UnaryCallPolicy consumerCallPolicy(BeanFactory beans, ObjectProvider<MetricsProvider> metrics) {
        return new ConsumerGovernance(props.getGovernance().getConsumerRules(), name -> {
            if (!beans.containsBean(name) || !beans.isTypeMatch(name, RpcFallback.class)) {
                throw new IllegalArgumentException("fallback-bean must name an RpcFallback bean: " + name);
            }
            return (method, args, cause) -> beans.getBean(name, RpcFallback.class).recover(method, args, cause);
        }, metrics.getIfAvailable(MetricsRegistry::get));
    }

    @Bean
    @ConditionalOnMissingBean
    public RpcWarmupStatus rpcWarmupStatus() {
        return new RpcWarmupStatus();
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    public RpcWarmupRunner rpcWarmupRunner(RegistryDiscovery discovery, RpcClient client,
                                           RpcWarmupStatus status, RpcReferencedBeanPostProcessor referenced) {
        return new RpcWarmupRunner(discovery, client, status, props, referenced);
    }

    @Bean
    public ReferFactory referFactory(RegistryDiscovery discovery, RpcClient rpcClient, UnaryCallPolicy policy) {
        return new ReferFactory(discovery, rpcClient, policy);
    }

    @Bean
    public RpcServicePublisher rpcServicePublisher(RpcServer server, Registry registry, RpcProperties props, TransportFactory factory,
                                                   ListableBeanFactory beans) {
        return new RpcServicePublisher(server, registry, props, factory.type(), beans);
    }

    @Bean
    public RpcServiceBeanPostProcessor rpcServiceBeanPostProcessor() {
        return new RpcServiceBeanPostProcessor();
    }

    @Bean
    public RpcReferencedBeanPostProcessor rpcReferencedBeanPostProcessor() {
        return new RpcReferencedBeanPostProcessor();
    }

    @PreDestroy
    public void destroy() {
        log.info("rpc shutting down");
    }
}
