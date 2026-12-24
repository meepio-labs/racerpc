package com.meepio.middleware.rpc.registry.consul;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.NotifyListener;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.registry.RegistryConfig;
import com.meepio.middleware.rpc.registry.RegistryFactory;
import com.meepio.middleware.rpc.registry.SubscribeOptions;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Consul 注册、健康发现、订阅与注销的端到端测试，使用 JDK 内置 HttpServer 模拟 Consul Agent。
 */
public class ConsulRegistryTest {

    private static final String SERVICE_KEY = "default/com.example.OrderService:1.0.0";

    private FakeConsul consul;
    private ConsulRegistry registry;

    @Before
    public void setUp() throws Exception {
        consul = new FakeConsul();
        registry = new ConsulRegistry(config());
    }

    @After
    public void tearDown() {
        if (registry != null) {
            registry.close();
        }
        if (consul != null) {
            consul.stop();
        }
    }

    @Test
    public void factoryIsDiscoverableThroughSpi() {
        RegistryFactory factory = new ConsulRegistryFactory();
        assertEquals("consul", factory.type());
        assertNotNull(getClass().getClassLoader().getResource(
                "META-INF/rpc/com.meepio.middleware.rpc.registry.RegistryFactory"));
    }

    @Test
    public void registerSubscribeAndUnregister() throws Exception {
        registry.register(instance("127.0.0.1", 19001, 1.0d), RegisterOptions.defaultInstance());
        registry.register(instance("127.0.0.1", 19002, 3.0d), RegisterOptions.defaultInstance());

        List<InstanceInfo> listed = registry.list(SERVICE_KEY);
        assertEquals(2, listed.size());
        assertEquals("127.0.0.1:19001", listed.get(0).address());
        assertEquals("127.0.0.1:19002", listed.get(1).address());
        assertEquals(3.0d, listed.get(1).getWeight(), 0.0001d);
        assertEquals("native", listed.get(1).getTransportType());
        assertEquals("meta-19002", listed.get(1).getMetadata().get("zone"));

        BlockingQueue<List<InstanceInfo>> events = new LinkedBlockingQueue<List<InstanceInfo>>();
        registry.subscribe(SERVICE_KEY, SubscribeOptions.defaultInstance(), listener(events));

        assertTrue(awaitSize(events, 2, 5000L));
        registry.register(instance("127.0.0.1", 19003, 1.0d), RegisterOptions.defaultInstance());
        assertTrue(awaitSize(events, 3, 5000L));
        registry.unregister(instance("127.0.0.1", 19003, 1.0d));
        assertTrue(awaitSize(events, 2, 5000L));

        waitUntil(() -> consul.checkPasses.get() > 0, 3000L);
        assertTrue("TTL keepalive should reach Consul", consul.checkPasses.get() > 0);

        registry.unsubscribe(SERVICE_KEY);
        registry.close();
        registry = null;
        assertTrue("close should deregister local instances", consul.services.isEmpty());
    }

    @Test
    public void credentialsArePropagatedToConsul() throws Exception {
        registry.register(instance("127.0.0.1", 19011, 1.0d), RegisterOptions.defaultInstance());
        registry.list(SERVICE_KEY);
        assertEquals("secret-token", consul.lastToken);
        assertEquals("Basic " + java.util.Base64.getEncoder()
                        .encodeToString("user:pass".getBytes(StandardCharsets.UTF_8)),
                consul.lastAuthorization);
    }

    @Test
    public void listFallsBackToCacheWhenConsulIsDown() throws Exception {
        registry.register(instance("127.0.0.1", 19021, 1.0d), RegisterOptions.defaultInstance());
        assertEquals(1, registry.list(SERVICE_KEY).size());

        consul.stop();

        List<InstanceInfo> cached = registry.list(SERVICE_KEY);
        assertEquals(1, cached.size());
        assertEquals("127.0.0.1:19021", cached.get(0).address());
    }

    @Test
    public void subscriptionsSharePollerAndUnsubscribeIndependently() throws Exception {
        BlockingQueue<List<InstanceInfo>> firstEvents =
                new LinkedBlockingQueue<List<InstanceInfo>>();
        BlockingQueue<List<InstanceInfo>> secondEvents =
                new LinkedBlockingQueue<List<InstanceInfo>>();
        NotifyListener first = listener(firstEvents);
        NotifyListener second = listener(secondEvents);

        registry.subscribe(SERVICE_KEY, SubscribeOptions.defaultInstance(), first);
        registry.subscribe(SERVICE_KEY, SubscribeOptions.defaultInstance(), second);
        assertTrue(awaitSize(firstEvents, 0, 5000L));
        assertTrue(awaitSize(secondEvents, 0, 5000L));

        registry.register(instance("127.0.0.1", 19031, 1.0d), RegisterOptions.defaultInstance());
        assertTrue(awaitSize(firstEvents, 1, 5000L));
        assertTrue(awaitSize(secondEvents, 1, 5000L));

        registry.unsubscribe(SERVICE_KEY, first);
        registry.register(instance("127.0.0.1", 19032, 1.0d), RegisterOptions.defaultInstance());
        assertTrue(awaitSize(secondEvents, 2, 5000L));
        assertNull("unsubscribed listener must not receive later updates",
                firstEvents.poll(500L, TimeUnit.MILLISECONDS));

        registry.unregister(instance("127.0.0.1", 19032, 1.0d));
        assertTrue(awaitSize(secondEvents, 1, 5000L));
        registry.unsubscribe(SERVICE_KEY, second);
        registry.register(instance("127.0.0.1", 19033, 1.0d), RegisterOptions.defaultInstance());
        assertNull("closed poller must stop notifying",
                secondEvents.poll(700L, TimeUnit.MILLISECONDS));
    }

    private RegistryConfig config() {
        Map<String, String> extra = new HashMap<String, String>();
        extra.put("ttlSeconds", "1");
        extra.put("pollIntervalMs", "200");
        extra.put("connectTimeoutMs", "300");
        extra.put("readTimeoutMs", "1000");
        extra.put("token", "secret-token");
        return new RegistryConfig()
                .setType("consul")
                .setAddress(consul.address())
                .setUsername("user")
                .setPassword("pass")
                .setExtra(extra);
    }

    private static InstanceInfo instance(String host, int port, double weight) {
        Map<String, String> metadata = new LinkedHashMap<String, String>();
        metadata.put("zone", "meta-" + port);
        return new InstanceInfo()
                .setServiceKey(SERVICE_KEY)
                .setHost(host)
                .setPort(port)
                .setTransportType("native")
                .setWeight(weight)
                .setMetadata(metadata);
    }

    private static NotifyListener listener(final BlockingQueue<List<InstanceInfo>> events) {
        return new NotifyListener() {
            @Override
            public void notify(String serviceKey, List<InstanceInfo> instances) {
                events.add(new ArrayList<InstanceInfo>(instances));
            }
        };
    }

    private static boolean awaitSize(BlockingQueue<List<InstanceInfo>> events, int expected, long timeoutMs)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            List<InstanceInfo> event = events.poll(deadline - System.currentTimeMillis(), TimeUnit.MILLISECONDS);
            if (event != null && event.size() == expected) {
                return true;
            }
        }
        return false;
    }

    private static boolean waitUntil(Condition condition, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.matches()) {
                return true;
            }
            Thread.sleep(50L);
        }
        return condition.matches();
    }

    private interface Condition {
        boolean matches();
    }

    /**
     * 最小可用的 Consul Agent 模拟：注册、注销、TTL 续约与健康查询。
     */
    private static final class FakeConsul {

        private final Gson gson = new Gson();
        private final ConcurrentMap<String, JsonObject> services = new ConcurrentHashMap<String, JsonObject>();
        private final AtomicInteger checkPasses = new AtomicInteger();
        private volatile String lastToken;
        private volatile String lastAuthorization;
        private HttpServer server;
        private int port;

        private FakeConsul() throws IOException {
            start();
        }

        private String address() {
            return "127.0.0.1:" + port;
        }

        private void start() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            port = server.getAddress().getPort();
            server.createContext("/", new HttpHandler() {
                @Override
                public void handle(HttpExchange exchange) throws IOException {
                    try {
                        route(exchange);
                    } catch (RuntimeException e) {
                        respond(exchange, 500, "{\"error\":\"" + e.getMessage() + "\"}");
                    }
                }
            });
            server.setExecutor(Executors.newFixedThreadPool(4));
            server.start();
        }

        private void stop() {
            if (server != null) {
                server.stop(0);
                server = null;
            }
        }

        private void route(HttpExchange exchange) throws IOException {
            String path = exchange.getRequestURI().getPath();
            lastToken = exchange.getRequestHeaders().getFirst("X-Consul-Token");
            lastAuthorization = exchange.getRequestHeaders().getFirst("Authorization");
            if (path.equals("/v1/agent/service/register")) {
                JsonObject body = JsonParser.parseString(read(exchange.getRequestBody())).getAsJsonObject();
                services.put(body.get("ID").getAsString(), body);
                respond(exchange, 200, "");
                return;
            }
            if (path.startsWith("/v1/agent/service/deregister/")) {
                services.remove(decode(path.substring("/v1/agent/service/deregister/".length())));
                respond(exchange, 200, "");
                return;
            }
            if (path.startsWith("/v1/agent/check/pass/service:")) {
                checkPasses.incrementAndGet();
                respond(exchange, 200, "");
                return;
            }
            if (path.startsWith("/v1/health/service/")) {
                respond(exchange, 200, gson.toJson(health(decode(path.substring("/v1/health/service/".length())))));
                return;
            }
            respond(exchange, 404, "{\"error\":\"not found\"}");
        }

        private JsonArray health(String serviceName) {
            JsonArray entries = new JsonArray();
            for (JsonObject service : services.values()) {
                if (!serviceName.equals(service.get("Name").getAsString())) {
                    continue;
                }
                JsonObject node = new JsonObject();
                node.addProperty("Address", service.get("Address").getAsString());
                JsonObject entry = new JsonObject();
                entry.add("Node", node);
                JsonObject view = new JsonObject();
                view.addProperty("Address", service.get("Address").getAsString());
                view.addProperty("Port", service.get("Port").getAsInt());
                view.add("Meta", service.get("Meta"));
                view.add("Weights", service.get("Weights"));
                entry.add("Service", view);
                entries.add(entry);
            }
            return entries;
        }

        private static String decode(String value) {
            try {
                return URLDecoder.decode(value, "UTF-8");
            } catch (Exception e) {
                throw new IllegalStateException("decode failed: " + value, e);
            }
        }

        private static String read(InputStream input) throws IOException {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buffer = new byte[1024];
            int read;
            while ((read = input.read(buffer)) >= 0) {
                out.write(buffer, 0, read);
            }
            return new String(out.toByteArray(), StandardCharsets.UTF_8);
        }

        private static void respond(HttpExchange exchange, int status, String body) throws IOException {
            byte[] payload = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, payload.length == 0 ? -1 : payload.length);
            if (payload.length > 0) {
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(payload);
                }
            }
            exchange.close();
        }
    }
}
