package com.meepio.middleware.rpc.spring;

import com.meepio.middleware.rpc.extension.ExtensionLoader;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.transport.ProviderProtocol;
import com.meepio.middleware.rpc.transport.TransportFactory;
import com.meepio.middleware.rpc.transport.TransportServer;
import com.meepio.middleware.rpc.transport.TlsSettings;
import java.util.*;
import java.util.function.Consumer;

/** All endpoints bound by one provider share its RpcServer and admission quotas. */
final class ProtocolListeners implements TransportServer {
    private final Map<String, TransportServer> servers = new LinkedHashMap<>();
    private final Map<String, Integer> ports = new LinkedHashMap<>();

    ProtocolListeners(Map<String, Integer> configured, TransportFactory defaultFactory, TlsSettings tls) {
        Set<Integer> fixedPorts = new HashSet<>();
        for (Map.Entry<String, Integer> entry : configured.entrySet()) {
            String type = entry.getKey();
            Integer port = entry.getValue();
            if (port == null || port < 0 || port > 65535 || (port != 0 && !fixedPorts.add(port))) {
                throw new IllegalArgumentException("Invalid or duplicate rpc.provider.listeners port for " + type + ": " + port);
            }
            ProviderProtocol adapter = ExtensionLoader.get(ProviderProtocol.class).getExtension(type);
            TransportServer server;
            if (adapter != null) {
                server = adapter.createListener(tls);
            } else {
                TransportFactory factory = type.equals(defaultFactory.type()) ? defaultFactory
                        : ExtensionLoader.get(TransportFactory.class).getExtension(type);
                if (factory == null) throw new IllegalArgumentException("No provider protocol adapter for " + type);
                server = factory == defaultFactory ? factory.createServer(port) : factory.withTls(tls).createServer(port);
            }
            servers.put(type, server);
            ports.put(type, port);
        }
    }

    @Override
    public void onConnectionChange(java.util.function.BiConsumer<String, Integer> observer) {
        servers.values().forEach(server -> server.onConnectionChange(observer));
    }

    @Override
    public void onConnectionClosed(Consumer<Object> observer) {
        servers.values().forEach(server -> server.onConnectionClosed(observer));
    }

    @Override
    public void setMaxConnections(int maxConnections) {
        servers.values().forEach(server -> server.setMaxConnections(maxConnections));
    }

    @Override
    public void setWriteBufferWaterMark(int low, int high) {
        servers.values().forEach(server -> server.setWriteBufferWaterMark(low, high));
    }

    List<String> export(String key, Class<?> api, Object bean, RpcProperties.ServiceExposure rule) {
        List<String> published = new ArrayList<>();
        for (String type : rule == null ? servers.keySet() : rule.getProtocols()) {
            TransportServer server = servers.get(type);
            Map<String, String> contract = rule == null ? Collections.emptyMap()
                    : rule.getContracts().getOrDefault(type, Collections.emptyMap());
            if (server instanceof ProviderProtocol.Listener) {
                if (!((ProviderProtocol.Listener) server).export(key, api, bean, contract)) {
                    if (rule == null) continue;
                    throw new IllegalArgumentException("Missing " + type + " contract for " + key);
                }
            } else if (!contract.isEmpty()) {
                throw new IllegalArgumentException(type + " does not accept a contract for " + key);
            }
            published.add(type);
        }
        return published;
    }

    Set<String> types() { return servers.keySet(); }
    int boundPort(String type) { return servers.get(type).boundPort(); }

    @Override
    public void bind(int ignored, Consumer<Frame> processor) {
        servers.forEach((type, server) -> {
            server.bind(ports.get(type), frame -> processor.accept(frame.setInboundProtocol(type)));
            org.slf4j.LoggerFactory.getLogger(ProtocolListeners.class)
                    .info("RPC listener {} started on port {}", type, server.boundPort());
        });
    }

    @Override
    public int boundPort() { return servers.values().iterator().next().boundPort(); }

    @Override
    public boolean isActive() {
        // 没有任何监听器时不能算存活，否则 consumer-only 场景会误报就绪。
        return !servers.isEmpty() && servers.values().stream().allMatch(TransportServer::isActive);
    }

    @Override
    public void shutdownGracefully() {
        RuntimeException failure = null;
        for (TransportServer server : servers.values()) {
            try {
                server.shutdownGracefully();
            } catch (RuntimeException e) {
                if (failure == null) failure = e;
                else failure.addSuppressed(e);
            }
        }
        if (failure != null) throw failure;
    }
}
