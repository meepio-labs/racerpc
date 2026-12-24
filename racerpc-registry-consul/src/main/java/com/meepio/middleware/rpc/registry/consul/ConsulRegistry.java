package com.meepio.middleware.rpc.registry.consul;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.NotifyListener;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.registry.Registry;
import com.meepio.middleware.rpc.registry.RegistryConfig;
import com.meepio.middleware.rpc.registry.RegistryException;
import com.meepio.middleware.rpc.registry.SubscribeOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Consul Registry 适配，直接使用 Consul HTTP API，无额外客户端依赖。
 * <p>
 * 注册使用 agent service register；临时实例附带 TTL check 并按 TTL/3 续约，
 * 非临时实例不带 check，由调用方显式注销。订阅按 pollIntervalMs 拉取
 * {@code /v1/health/service?passing=true}，实例列表变化时通知，并在 Consul
 * 不可用时返回最近一次缓存。
 * <p>
 * 配置项（extra）：
 * <ul>
 *   <li>{@code token}：Consul ACL token，写入 X-Consul-Token。</li>
 *   <li>{@code ttlSeconds}：健康检查 TTL，默认 30，最小 1。</li>
 *   <li>{@code pollIntervalMs}：订阅轮询间隔，默认 5000，最小 200。</li>
 *   <li>{@code connectTimeoutMs} / {@code readTimeoutMs}：HTTP 超时，默认 2000 / 3000。</li>
 * </ul>
 * username/password 以 HTTP Basic 认证发送。
 */
public class ConsulRegistry implements Registry {

    private static final Logger log = LoggerFactory.getLogger(ConsulRegistry.class);

    private final String baseUrl;
    private final String token;
    private final String username;
    private final String password;
    private final String namespace;
    private final int connectTimeoutMs;
    private final int readTimeoutMs;
    private final int ttlSeconds;
    private final long pollIntervalMs;
    private final Gson gson = new Gson();
    private final ConcurrentMap<String, List<InstanceInfo>> cache = new ConcurrentHashMap<String, List<InstanceInfo>>();
    private final ConcurrentMap<String, ServicePoller> pollers = new ConcurrentHashMap<String, ServicePoller>();
    private final Object subscriptionLock = new Object();
    private final ConcurrentMap<String, Registration> registered = new ConcurrentHashMap<String, Registration>();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2, runnable -> {
        Thread thread = new Thread(runnable, "racerpc-consul-registry");
        thread.setDaemon(true);
        return thread;
    });
    private volatile boolean closed;

    public ConsulRegistry(RegistryConfig config) {
        if (config == null || isBlank(config.getAddress())) {
            throw new IllegalArgumentException("rpc.registry.address is required for Consul");
        }
        this.baseUrl = normalizeBaseUrl(config.getAddress());
        this.token = extra(config, "token");
        this.username = config.getUsername();
        this.password = config.getPassword();
        this.namespace = isBlank(config.getNamespace()) ? null : config.getNamespace().trim();
        this.connectTimeoutMs = intExtra(config, "connectTimeoutMs", 2000);
        this.readTimeoutMs = intExtra(config, "readTimeoutMs", 3000);
        this.ttlSeconds = Math.max(1, intExtra(config, "ttlSeconds", 30));
        this.pollIntervalMs = Math.max(200L, (long) intExtra(config, "pollIntervalMs", 5000));
        log.info("consul registry configured: {} ttl={}s poll={}ms", baseUrl, ttlSeconds, pollIntervalMs);
    }

    @Override
    public void register(InstanceInfo instance, RegisterOptions opts) throws RegistryException {
        validate(instance);
        RegisterOptions options = opts == null ? RegisterOptions.defaultInstance() : opts;
        String key = instanceKey(instance);
        Registration previous = registered.remove(key);
        if (previous != null) {
            previous.cancel();
        }
        String serviceId = serviceId(instance);
        try {
            Map<String, Object> body = new LinkedHashMap<String, Object>();
            body.put("ID", serviceId);
            body.put("Name", serviceName(instance.getServiceKey()));
            body.put("Address", instance.getHost());
            body.put("Port", instance.getPort());
            body.put("Tags", Arrays.asList("racerpc", "serviceKey=" + instance.getServiceKey(),
                    "transportType=" + String.valueOf(instance.getTransportType())));
            body.put("Meta", meta(instance));
            body.put("Weights", Collections.singletonMap("Passing", weight(instance.getWeight())));
            if (options.isEphemeral()) {
                Map<String, Object> check = new LinkedHashMap<String, Object>();
                check.put("TTL", ttlSeconds + "s");
                check.put("Status", "passing");
                check.put("DeregisterCriticalServiceAfter", Math.max(60, ttlSeconds * 3) + "s");
                body.put("Check", check);
            }
            request("PUT", "/v1/agent/service/register", gson.toJson(body));
            Registration registration = new Registration(serviceId);
            if (options.isEphemeral()) {
                long interval = Math.max(300L, ttlSeconds * 1000L / 3L);
                registration.keepalive = scheduler.scheduleAtFixedRate(
                        () -> keepalive(serviceId), interval, interval, TimeUnit.MILLISECONDS);
            }
            registered.put(key, registration);
            log.info("consul registered: {} @ {} id={}", instance.getServiceKey(), instance.address(), serviceId);
        } catch (Exception e) {
            throw new RegistryException("consul register failed: " + instance.getServiceKey(), e);
        }
    }

    @Override
    public void unregister(InstanceInfo instance) throws RegistryException {
        if (instance == null) {
            return;
        }
        Registration registration = registered.remove(instanceKey(instance));
        String serviceId = registration != null ? registration.serviceId : serviceId(instance);
        if (registration != null) {
            registration.cancel();
        }
        try {
            request("PUT", "/v1/agent/service/deregister/" + encode(serviceId), null);
            log.info("consul unregistered: {} @ {}", instance.getServiceKey(), instance.address());
        } catch (Exception e) {
            throw new RegistryException("consul unregister failed: " + instance.getServiceKey(), e);
        }
    }

    @Override
    public void subscribe(String serviceKey, SubscribeOptions opts, NotifyListener listener) throws RegistryException {
        if (isBlank(serviceKey) || listener == null) {
            throw new IllegalArgumentException("serviceKey and listener are required");
        }
        ServicePoller poller;
        while (true) {
            synchronized (subscriptionLock) {
                poller = pollers.get(serviceKey);
                if (poller == null) {
                    poller = new ServicePoller(serviceKey);
                    pollers.put(serviceKey, poller);
                }
            }
            if (poller.addListener(listener)) {
                break;
            }
            synchronized (subscriptionLock) {
                pollers.remove(serviceKey, poller);
            }
        }
        synchronized (subscriptionLock) {
            if (pollers.get(serviceKey) == poller) {
                poller.start();
            }
        }
        log.info("consul subscribed: {}", serviceKey);
    }

    @Override
    public void unsubscribe(String serviceKey) {
        ServicePoller poller;
        synchronized (subscriptionLock) {
            poller = pollers.remove(serviceKey);
        }
        if (poller != null) {
            poller.close();
        }
    }

    @Override
    public void unsubscribe(String serviceKey, NotifyListener listener) {
        synchronized (subscriptionLock) {
            ServicePoller poller = pollers.get(serviceKey);
            if (poller == null || listener == null || !poller.removeListener(listener)) {
                return;
            }
            if (poller.isEmpty() && pollers.remove(serviceKey, poller)) {
                poller.close();
            }
        }
    }

    @Override
    public List<InstanceInfo> list(String serviceKey) {
        try {
            List<InstanceInfo> list = fetch(serviceKey);
            cache.put(serviceKey, list);
            return list;
        } catch (Exception e) {
            log.warn("consul list failed, fallback to cache: {}", serviceKey, e);
            List<InstanceInfo> cached = cache.get(serviceKey);
            return cached != null ? cached : new ArrayList<InstanceInfo>();
        }
    }

    @Override
    public void close() {
        closed = true;
        for (ServicePoller poller : pollers.values()) {
            poller.close();
        }
        pollers.clear();
        for (Registration registration : registered.values()) {
            registration.cancel();
            try {
                request("PUT", "/v1/agent/service/deregister/" + encode(registration.serviceId), null);
            } catch (Exception e) {
                log.warn("consul deregister on close failed: {}", registration.serviceId, e);
            }
        }
        registered.clear();
        scheduler.shutdownNow();
    }

    private List<InstanceInfo> fetch(String serviceKey) throws IOException {
        String name = serviceName(serviceKey);
        String body = request("GET", "/v1/health/service/" + encode(name) + "?passing=true", null);
        List<InstanceInfo> result = new ArrayList<InstanceInfo>();
        JsonElement root = JsonParser.parseString(body);
        if (root == null || !root.isJsonArray()) {
            return result;
        }
        JsonArray entries = root.getAsJsonArray();
        for (JsonElement element : entries) {
            if (!element.isJsonObject()) {
                continue;
            }
            JsonObject entry = element.getAsJsonObject();
            JsonObject service = object(entry, "Service");
            JsonObject node = object(entry, "Node");
            if (service == null) {
                continue;
            }
            String host = string(service, "Address");
            if (isBlank(host) && node != null) {
                host = string(node, "Address");
            }
            int port = integer(service, "Port", 0);
            if (isBlank(host) || port <= 0) {
                continue;
            }
            Map<String, String> meta = stringMap(object(service, "Meta"));
            InstanceInfo info = new InstanceInfo()
                    .setServiceKey(serviceKey)
                    .setHost(host)
                    .setPort(port)
                    .setTransportType(meta.get("transportType"))
                    .setMetadata(meta);
            String weight = meta.get("weight");
            if (!isBlank(weight)) {
                try {
                    info.setWeight(Double.parseDouble(weight));
                } catch (NumberFormatException e) {
                    log.warn("consul invalid weight '{}' for {}", weight, info.address());
                }
            }
            JsonObject weights = object(service, "Weights");
            if (weights != null && info.getWeight() == 1.0d) {
                int passing = integer(weights, "Passing", 1);
                if (passing > 0) {
                    info.setWeight(passing);
                }
            }
            result.add(info);
        }
        return dedupeAndSort(result);
    }

    private void keepalive(String serviceId) {
        if (closed) {
            return;
        }
        try {
            request("PUT", "/v1/agent/check/pass/service:" + encode(serviceId), null);
        } catch (Exception e) {
            log.warn("consul keepalive failed: {}", serviceId, e);
        }
    }

    private String request(String method, String path, String body) throws IOException {
        HttpURLConnection connection = (HttpURLConnection) new URL(baseUrl + path).openConnection();
        connection.setRequestMethod(method);
        connection.setConnectTimeout(connectTimeoutMs);
        connection.setReadTimeout(readTimeoutMs);
        connection.setRequestProperty("Accept", "application/json");
        if (!isBlank(token)) {
            connection.setRequestProperty("X-Consul-Token", token);
        }
        if (!isBlank(username)) {
            String credentials = username + ":" + (password == null ? "" : password);
            connection.setRequestProperty("Authorization", "Basic " + Base64.getEncoder()
                    .encodeToString(credentials.getBytes(StandardCharsets.UTF_8)));
        }
        if (body != null) {
            connection.setDoOutput(true);
            connection.setRequestProperty("Content-Type", "application/json");
            try (OutputStream out = connection.getOutputStream()) {
                out.write(body.getBytes(StandardCharsets.UTF_8));
            }
        }
        int status = connection.getResponseCode();
        InputStream stream = status >= 200 && status < 300
                ? connection.getInputStream() : connection.getErrorStream();
        String response = read(stream);
        connection.disconnect();
        if (status < 200 || status >= 300) {
            throw new IOException("consul " + method + " " + path + " failed: " + status + " " + abbreviate(response));
        }
        return response;
    }

    private static String read(InputStream stream) throws IOException {
        if (stream == null) {
            return "";
        }
        StringBuilder builder = new StringBuilder();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))) {
            char[] buffer = new char[1024];
            int read;
            while ((read = reader.read(buffer)) >= 0) {
                builder.append(buffer, 0, read);
            }
        }
        return builder.toString();
    }

    private Map<String, String> meta(InstanceInfo instance) {
        Map<String, String> meta = new LinkedHashMap<String, String>();
        meta.put("serviceKey", instance.getServiceKey());
        meta.put("weight", String.valueOf(instance.getWeight()));
        if (instance.getTransportType() != null) {
            meta.put("transportType", instance.getTransportType());
        }
        if (instance.getMetadata() != null) {
            for (Map.Entry<String, String> entry : instance.getMetadata().entrySet()) {
                if (entry.getKey() != null && !meta.containsKey(entry.getKey())) {
                    meta.put(entry.getKey(), entry.getValue());
                }
            }
        }
        return meta;
    }

    private String serviceName(String serviceKey) {
        String hashed = namespace == null ? serviceKey : namespace + "/" + serviceKey;
        return "racerpc-" + sha256(hashed).substring(0, 32);
    }

    private String serviceId(InstanceInfo instance) {
        String host = instance.getHost().replaceAll("[^A-Za-z0-9_.-]", "_");
        return serviceName(instance.getServiceKey()) + "-" + host + "-" + instance.getPort();
    }

    private static String sha256(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(digest.length * 2);
            for (byte b : digest) {
                hex.append(Character.forDigit((b >> 4) & 0xF, 16));
                hex.append(Character.forDigit(b & 0xF, 16));
            }
            return hex.toString();
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static int weight(double value) {
        return Math.max(1, (int) Math.round(value));
    }

    private static List<InstanceInfo> dedupeAndSort(List<InstanceInfo> instances) {
        Collections.sort(instances, new Comparator<InstanceInfo>() {
            @Override
            public int compare(InstanceInfo left, InstanceInfo right) {
                return left.address().compareTo(right.address());
            }
        });
        List<InstanceInfo> result = new ArrayList<InstanceInfo>();
        Set<String> seen = new LinkedHashSet<String>();
        for (InstanceInfo instance : instances) {
            if (seen.add(instance.address())) {
                result.add(instance);
            }
        }
        return result;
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

    private static JsonObject object(JsonObject parent, String name) {
        JsonElement element = parent.get(name);
        return element != null && element.isJsonObject() ? element.getAsJsonObject() : null;
    }

    private static String string(JsonObject object, String name) {
        JsonElement element = object.get(name);
        return element == null || element.isJsonNull() ? null : element.getAsString();
    }

    private static int integer(JsonObject object, String name, int fallback) {
        JsonElement element = object.get(name);
        if (element == null || element.isJsonNull()) {
            return fallback;
        }
        return element.getAsInt();
    }

    private static Map<String, String> stringMap(JsonObject object) {
        Map<String, String> result = new LinkedHashMap<String, String>();
        if (object == null) {
            return result;
        }
        for (Map.Entry<String, JsonElement> entry : object.entrySet()) {
            if (!entry.getValue().isJsonNull()) {
                result.put(entry.getKey(), entry.getValue().getAsString());
            }
        }
        return result;
    }

    private static String normalizeBaseUrl(String address) {
        String value = address.trim();
        if (!value.startsWith("http://") && !value.startsWith("https://")) {
            value = "http://" + value;
        }
        while (value.endsWith("/")) {
            value = value.substring(0, value.length() - 1);
        }
        return value;
    }

    private static String encode(String value) {
        try {
            return URLEncoder.encode(value, "UTF-8").replace("+", "%20");
        } catch (Exception e) {
            throw new IllegalStateException("encode failed: " + value, e);
        }
    }

    private static String abbreviate(String value) {
        if (value == null) {
            return "";
        }
        String trimmed = value.trim();
        return trimmed.length() <= 300 ? trimmed : trimmed.substring(0, 300) + "...";
    }

    private static void validate(InstanceInfo instance) {
        if (instance == null || isBlank(instance.getServiceKey()) || isBlank(instance.getHost())
                || instance.getPort() <= 0) {
            throw new IllegalArgumentException("serviceKey, host and port are required");
        }
    }

    private static String instanceKey(InstanceInfo instance) {
        return instance.getServiceKey() + "@" + instance.address();
    }

    private static String extra(RegistryConfig config, String name) {
        return config.getExtra() == null ? null : config.getExtra().get(name);
    }

    private static int intExtra(RegistryConfig config, String name, int fallback) {
        String value = extra(config, name);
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

    private final class ServicePoller implements Runnable {

        private final String serviceKey;
        private final CopyOnWriteArrayList<NotifyListener> listeners =
                new CopyOnWriteArrayList<NotifyListener>();
        private final Object notificationLock = new Object();
        private final AtomicBoolean started = new AtomicBoolean();
        private volatile boolean pollerClosed;
        private volatile List<InstanceInfo> lastNotified;
        private volatile ScheduledFuture<?> future;

        private ServicePoller(String serviceKey) {
            this.serviceKey = serviceKey;
        }

        private void start() {
            if (started.compareAndSet(false, true) && !pollerClosed && !closed) {
                future = scheduler.scheduleWithFixedDelay(this, 0L, pollIntervalMs, TimeUnit.MILLISECONDS);
            }
        }

        private boolean addListener(NotifyListener listener) {
            synchronized (notificationLock) {
                if (pollerClosed || closed) {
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

        private boolean removeListener(NotifyListener listener) {
            return listeners.remove(listener);
        }

        private boolean isEmpty() {
            return listeners.isEmpty();
        }

        @Override
        public void run() {
            if (pollerClosed || closed) {
                return;
            }
            try {
                List<InstanceInfo> instances = fetch(serviceKey);
                synchronized (notificationLock) {
                    if (pollerClosed || closed) {
                        return;
                    }
                    cache.put(serviceKey, instances);
                    if (!sameInstances(lastNotified, instances)) {
                        lastNotified = instances;
                        notifyListeners(instances);
                    }
                }
            } catch (Exception e) {
                log.warn("consul poll failed: {}", serviceKey, e);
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
                log.warn("consul listener failed: {}", serviceKey, e);
            }
        }

        private void close() {
            pollerClosed = true;
            ScheduledFuture<?> scheduled = future;
            if (scheduled != null) {
                scheduled.cancel(false);
            }
        }
    }

    private static final class Registration {

        private final String serviceId;
        private volatile ScheduledFuture<?> keepalive;

        private Registration(String serviceId) {
            this.serviceId = serviceId;
        }

        private void cancel() {
            ScheduledFuture<?> scheduled = keepalive;
            if (scheduled != null) {
                scheduled.cancel(false);
            }
        }
    }
}
