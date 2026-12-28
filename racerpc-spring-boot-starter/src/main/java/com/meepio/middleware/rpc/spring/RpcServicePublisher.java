package com.meepio.middleware.rpc.spring;

import com.meepio.middleware.rpc.core.LifecycleManager;
import com.meepio.middleware.rpc.protocol.ConsistencyLevel;
import com.meepio.middleware.rpc.core.RpcServer;
import com.meepio.middleware.rpc.core.ServiceKeyUtil;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.registry.Registry;

import javax.annotation.PreDestroy;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.*;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.SmartInitializingSingleton;

/** Owns the registrations and the shared listener of this Spring context. */
public class RpcServicePublisher implements SmartInitializingSingleton {
    private final RpcServer server;
    private final Registry registry;
    private final ListableBeanFactory beans;
    private final RpcProperties props;
    private final String defaultType;
    private final ProtocolListeners listeners;
    private final Map<String, RpcProperties.ServiceExposure> rules = new LinkedHashMap<>();
    private final Map<String, List<String>> exports = new LinkedHashMap<>();
    private final List<InstanceInfo> instances = new ArrayList<>();
    /** Provider 注册模式：由 rpc.registry.consistencyLevel 解析，AP 临时实例 / CP 持久实例。 */
    private final ConsistencyLevel consistencyLevel;
    private boolean started;
    private boolean ready;

    RpcServicePublisher(RpcServer server, Registry registry, RpcProperties props, String defaultType, ListableBeanFactory beans) {
        this.beans = beans;
        this.server = server;
        this.registry = registry;
        this.props = props;
        this.defaultType = defaultType;
        // 启动期解析配置：非法一致性级别在 Bean 创建阶段 fail-fast。
        this.consistencyLevel = props.getRegistry().resolveConsistencyLevel();
        this.listeners = server.getTransportServer() instanceof ProtocolListeners
                ? (ProtocolListeners) server.getTransportServer() : null;
        Set<String> enabled = listeners == null ? Collections.singleton(defaultType) : listeners.types();
        for (RpcProperties.ServiceExposure rule : props.getProvider().getServices()) {
            String key = rule.getServiceKey();
            if (key == null || key.trim().isEmpty() || rules.putIfAbsent(key, rule) != null) {
                throw new IllegalArgumentException("Missing or duplicate rpc.provider.services service-key: " + key);
            }
            Set<String> protocols = rule.getProtocols();
            if (protocols.isEmpty() || !enabled.containsAll(protocols)) {
                throw new IllegalArgumentException("Invalid protocols " + protocols + " for " + key + ", enabled: " + enabled);
            }
            if (!protocols.containsAll(rule.getContracts().keySet())
                    || (listeners == null && !rule.getContracts().isEmpty())) {
                throw new IllegalArgumentException("Contract must target a selected protocol listener for " + key);
            }
            if (listeners != null) server.setServiceProtocols(key, protocols);
        }
    }

    synchronized void publish(RpcService annotation, Object implementation) {
        Class<?> api = annotation.interfaceClass();
        String key = ServiceKeyUtil.build(annotation.group(), api.getName(), annotation.version());
        if (exports.containsKey(key)) throw new IllegalArgumentException("Duplicate RPC service: " + key);
        List<String> types = listeners == null ? Collections.singletonList(defaultType)
                : listeners.export(key, api, implementation, rules.get(key));
        server.export(key, api, implementation);
        exports.put(key, types);
        if (ready) {
            if (!started) {
                start();
                return;
            }
            try {
                register(key, types);
            } catch (RuntimeException e) {
                close();
                throw e;
            }
        }
    }

    @Override
    public synchronized void afterSingletonsInstantiated() {
        // Explicit exports can refer to lazy Spring beans. Resolve these before opening any ports.
        Set<String> missing = new LinkedHashSet<>(rules.keySet());
        missing.removeAll(exports.keySet());
        if (!missing.isEmpty()) {
            for (String name : beans.getBeanNamesForAnnotation(RpcService.class)) {
                RpcService service = beans.findAnnotationOnBean(name, RpcService.class);
                if (service != null && missing.contains(ServiceKeyUtil.build(service.group(),
                        service.interfaceClass().getName(), service.version()))) {
                    beans.getBean(name);
                }
            }
            missing.removeAll(exports.keySet());
            if (!missing.isEmpty()) throw new IllegalArgumentException("No @RpcService for configured service keys: " + missing);
        }
        ready = true;
        if (!exports.isEmpty()) {
            try {
                start();
            } catch (RuntimeException e) {
                throw new org.springframework.beans.factory.BeanInitializationException("Cannot start RPC provider listeners", e);
            }
        }
    }

    private void start() {
        if (listeners != null) {
            boolean autoDetected = exports.keySet().stream().anyMatch(key -> !rules.containsKey(key));
            for (String type : listeners.types()) {
                if (autoDetected && exports.values().stream().noneMatch(types -> types.contains(type))) {
                    throw new IllegalStateException("No exported service contract for listener " + type);
                }
            }
        }
        try {
            server.start(props.getTransport().getPort());
            started = true;
            exports.forEach(this::register);
        } catch (RuntimeException e) {
            if (started) close();
            else server.shutdownGracefully();
            throw e;
        }
    }

    private void register(String key, List<String> types) {
        for (String type : types) {
            int port = listeners == null ? server.getTransportServer().boundPort() : listeners.boundPort(type);
            InstanceInfo instance = new InstanceInfo().setServiceKey(key).setHost(localHost())
                    .setPort(port).setTransportType(type);
            // Include the attempted registration in rollback if a remote write committed before an error.
            instances.add(instance);
            // 按 rpc.registry.consistencyLevel 选择 AP 临时实例或 CP 持久实例；每次构造新选项避免适配器修改共享状态。
            registry.register(instance, new RegisterOptions()
                    .setConsistencyLevel(consistencyLevel)
                    .setEphemeral(consistencyLevel != ConsistencyLevel.CP));
        }
    }

    private String localHost() {
        try {
            return InetAddress.getLocalHost().getHostAddress();
        } catch (UnknownHostException e) {
            return "127.0.0.1";
        }
    }

    @PreDestroy
    public synchronized void close() {
        if (started) {
            LifecycleManager.offline(server, registry, instances, RpcServer.DEFAULT_HANDLER_TIMEOUT_MS);
            instances.clear();
            started = false;
        }
    }
}
