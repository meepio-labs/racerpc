package com.meepio.middleware.rpc.registry.nacos;

import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.registry.Registry;
import com.meepio.middleware.rpc.registry.RegistryConfig;
import com.meepio.middleware.rpc.registry.RegistryException;
import org.junit.Assume;
import org.junit.Test;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * 真实 Nacos 上的跨语言验收：Java / Go / Python / Node 四种 SDK 注册到同一 group，
 * 互相发现，并覆盖注销、重启、group 隔离、可选 namespace 隔离与鉴权失败。
 * <p>
 * 该测试不在默认 surefire 执行范围内（类名以 IT 结尾），必须显式指定：
 * <pre>
 * mvn -pl racerpc-registry-nacos -am test \
 *   -Dtest=NacosCrossLanguageIT -Dsurefire.failIfNoSpecifiedTests=false \
 *   -Dracerpc.it.nacos.address=127.0.0.1:8848 \
 *   -Dracerpc.it.nacos.namespace=racerpc-acceptance \
 *   -Dracerpc.it.nacos.group=racerpc-it
 * </pre>
 * 未设置 {@code racerpc.it.nacos.address} 时整类跳过，避免把离线单测误当成真实联通已验证。
 * 账号密码只从环境变量 {@code RACERPC_NACOS_USERNAME} / {@code RACERPC_NACOS_PASSWORD} 读取，
 * 不落命令行。
 * <p>
 * 依赖产物：
 * <ul>
 *   <li>Go：{@code racerpc-go/build/racerpc-nacos-smoke}（{@code go build -tags nacos -o build/racerpc-nacos-smoke ./cmd/nacos-smoke}）</li>
 *   <li>Python：{@code racerpc-python/.venv} + {@code nacos-sdk-python}</li>
 *   <li>Node：{@code node} 在 PATH 中（Nacos 走 OpenAPI，无额外依赖）</li>
 * </ul>
 */
public class NacosCrossLanguageIT {

    private static final String DEFAULT_SERVICE_KEY =
            "racerpc-it/com.meepio.middleware.rpc.example.api.EchoService:1.0.0";
    private static final List<String> EXPECTED_SDKS = Arrays.asList("java", "go", "python", "node");

    @Test
    public void registersDiscoversRestartsAndIsolatesAcrossSdks() throws Exception {
        String address = address();
        Assume.assumeTrue("set -Dracerpc.it.nacos.address=<host:port> to run real Nacos acceptance",
                !isBlank(address));

        String runId = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        String baseGroup = setting("racerpc.it.nacos.group", "RACERPC_NACOS_GROUP", "racerpc-it");
        String group = baseGroup + "-" + runId;
        String otherGroup = baseGroup + "-other-" + runId;
        String cluster = setting("racerpc.it.nacos.cluster", "RACERPC_NACOS_CLUSTER", "DEFAULT");
        String namespace = setting("racerpc.it.nacos.namespace", "RACERPC_NACOS_NAMESPACE", "");
        String namespace2 = setting("racerpc.it.nacos.namespace2", "RACERPC_NACOS_NAMESPACE2", "");
        String serviceKey = setting("racerpc.it.nacos.serviceKey", "RACERPC_NACOS_SERVICE_KEY", DEFAULT_SERVICE_KEY);

        File workRoot = new File(projectRoot(), "target/nacos-cross-language/" + runId);
        assertTrue("cannot create work dir " + workRoot, workRoot.mkdirs() || workRoot.isDirectory());

        Registry registry = new NacosRegistry(config(address, namespace, group, cluster,
                credential("RACERPC_NACOS_USERNAME"), credential("RACERPC_NACOS_PASSWORD")));
        List<SmokeProcess> holders = new ArrayList<SmokeProcess>();
        try {
            InstanceInfo javaInstance = new InstanceInfo()
                    .setServiceKey(serviceKey)
                    .setHost("127.0.0.1")
                    .setPort(freePort())
                    .setWeight(1.5d)
                    .setTransportType("native")
                    .setMetadata(metadata("java", runId));
            registry.register(javaInstance, RegisterOptions.defaultInstance());

            SmokeProcess go = startHolder(address, namespace, group, cluster, serviceKey,
                    "go", newPort(), 2.5d, "native", runId, workRoot);
            holders.add(go);
            holders.add(startHolder(address, namespace, group, cluster, serviceKey,
                    "python", newPort(), 0.5d, "native", runId, workRoot));
            holders.add(startHolder(address, namespace, group, cluster, serviceKey,
                    "node", newPort(), 1.25d, "grpc", runId, workRoot));

            awaitInstances(registry, serviceKey, EXPECTED_SDKS.size(), runId);
            assertInstance(registry.list(serviceKey), "java", 1.5d, "native");
            assertInstance(registry.list(serviceKey), "go", 2.5d, "native");
            assertInstance(registry.list(serviceKey), "python", 0.5d, "native");
            assertInstance(registry.list(serviceKey), "node", 1.25d, "grpc");

            for (String sdk : Arrays.asList("go", "python", "node")) {
                assertDiscovery(address, namespace, group, cluster, serviceKey, sdk, runId,
                        EXPECTED_SDKS.size(), workRoot);
            }

            go.stop();
            holders.remove(go);
            awaitInstances(registry, serviceKey, EXPECTED_SDKS.size() - 1, runId);
            for (InstanceInfo instance : registry.list(serviceKey)) {
                assertTrue("deregistered Go instance still visible: " + instance,
                        !"go".equals(instance.getMetadata().get("sdk")));
            }

            SmokeProcess restarted = startHolder(address, namespace, group, cluster, serviceKey,
                    "go", newPort(), 2.5d, "native", runId, workRoot);
            holders.add(restarted);
            awaitInstances(registry, serviceKey, EXPECTED_SDKS.size(), runId);
            assertDiscovery(address, namespace, group, cluster, serviceKey, "go", runId,
                    EXPECTED_SDKS.size(), workRoot);

            Registry otherGroupRegistry = new NacosRegistry(config(address, namespace, otherGroup, cluster,
                    credential("RACERPC_NACOS_USERNAME"), credential("RACERPC_NACOS_PASSWORD")));
            try {
                otherGroupRegistry.register(new InstanceInfo()
                        .setServiceKey(serviceKey)
                        .setHost("127.0.0.1")
                        .setPort(freePort())
                        .setWeight(1.0d)
                        .setTransportType("native")
                        .setMetadata(metadata("java-other-group", runId)), RegisterOptions.defaultInstance());
                assertEquals("other group must only see its own instance, got "
                        + otherGroupRegistry.list(serviceKey), 1, otherGroupRegistry.list(serviceKey).size());
                awaitInstances(registry, serviceKey, EXPECTED_SDKS.size(), runId);
            } finally {
                otherGroupRegistry.close();
            }

            if (!isBlank(namespace2) && !namespace2.equals(namespace)) {
                Registry otherNamespaceRegistry = new NacosRegistry(config(address, namespace2, group, cluster,
                        credential("RACERPC_NACOS_USERNAME"), credential("RACERPC_NACOS_PASSWORD")));
                try {
                    otherNamespaceRegistry.register(new InstanceInfo()
                            .setServiceKey(serviceKey)
                            .setHost("127.0.0.1")
                            .setPort(freePort())
                            .setWeight(1.0d)
                            .setTransportType("native")
                            .setMetadata(metadata("java-other-namespace", runId)), RegisterOptions.defaultInstance());
                    assertEquals("other namespace must only see its own instance, got "
                            + otherNamespaceRegistry.list(serviceKey), 1,
                            otherNamespaceRegistry.list(serviceKey).size());
                    awaitInstances(registry, serviceKey, EXPECTED_SDKS.size(), runId);
                } finally {
                    otherNamespaceRegistry.close();
                }
            }
        } finally {
            for (SmokeProcess holder : holders) {
                holder.stopQuietly();
            }
            registry.close();
        }
    }

    /** 开启 Nacos 鉴权后，错误凭据必须被拒绝；未开启时该用例跳过。 */
    @Test
    public void rejectsBadCredentialsWhenAuthIsRequired() throws Exception {
        String address = address();
        Assume.assumeTrue("set -Dracerpc.it.nacos.address=<host:port> to run real Nacos acceptance",
                !isBlank(address));
        Assume.assumeTrue("set -Dracerpc.it.nacos.requireAuth=1 when the target Nacos enables auth",
                "1".equals(setting("racerpc.it.nacos.requireAuth", "RACERPC_NACOS_REQUIRE_AUTH", "0")));

        String runId = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        String group = setting("racerpc.it.nacos.group", "RACERPC_NACOS_GROUP", "racerpc-it") + "-auth-" + runId;
        Registry registry = new NacosRegistry(config(address,
                setting("racerpc.it.nacos.namespace", "RACERPC_NACOS_NAMESPACE", ""),
                group,
                setting("racerpc.it.nacos.cluster", "RACERPC_NACOS_CLUSTER", "DEFAULT"),
                "racerpc-acceptance-bogus", "racerpc-acceptance-bogus"));
        try {
            registry.register(new InstanceInfo()
                    .setServiceKey(setting("racerpc.it.nacos.serviceKey", "RACERPC_NACOS_SERVICE_KEY",
                            DEFAULT_SERVICE_KEY))
                    .setHost("127.0.0.1")
                    .setPort(freePort())
                    .setWeight(1.0d)
                    .setTransportType("native")
                    .setMetadata(metadata("java-bogus", runId)), RegisterOptions.defaultInstance());
            fail("Nacos accepted a bogus credential while auth is expected to be enabled");
        } catch (RegistryException expected) {
            assertNotNull(expected.getMessage());
        } finally {
            registry.close();
        }
    }

    private SmokeProcess startHolder(String address, String namespace, String group, String cluster,
                                     String serviceKey, String sdk, int port, double weight, String transport,
                                     String runId, File workRoot) throws Exception {
        File dir = new File(workRoot, sdk);
        assertTrue("cannot create " + dir, dir.mkdirs() || dir.isDirectory());
        List<String> command = new ArrayList<String>(runtimeCommand(sdk));
        command.add("register-hold");
        command.add(serviceKey);
        command.add("127.0.0.1");
        command.add(String.valueOf(port));
        command.add(String.valueOf(weight));

        ProcessBuilder builder = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .directory(dir);
        builder.environment().putAll(smokeEnvironment(address, namespace, group, cluster, runId, dir));
        builder.environment().put("RACERPC_NACOS_TRANSPORT", transport);
        SmokeProcess process = new SmokeProcess(sdk, builder.start());
        process.await("READY " + sdk, 120);
        return process;
    }

    private void assertDiscovery(String address, String namespace, String group, String cluster,
                                 String serviceKey, String sdk, String runId, int expectedCount,
                                 File workRoot) throws Exception {
        File dir = new File(workRoot, sdk + "-discover-" + System.nanoTime());
        assertTrue("cannot create " + dir, dir.mkdirs() || dir.isDirectory());
        List<String> command = new ArrayList<String>(runtimeCommand(sdk));
        command.add("discover");
        command.add(serviceKey);

        ProcessBuilder builder = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .directory(dir);
        builder.environment().putAll(smokeEnvironment(address, namespace, group, cluster, runId, dir));
        builder.environment().put("RACERPC_NACOS_EXPECT_INSTANCES", String.valueOf(expectedCount));
        builder.environment().put("RACERPC_NACOS_EXPECT_SDKS", join(EXPECTED_SDKS));

        SmokeProcess process = new SmokeProcess(sdk + "-discover", builder.start());
        int exit = process.waitFor(180);
        assertEquals("discover failed for " + sdk + ":\n" + process.transcript(), 0, exit);
        process.assertContains("DISCOVERY_OK " + sdk);
    }

    private Map<String, String> smokeEnvironment(String address, String namespace, String group,
                                                 String cluster, String runId, File workDir) {
        Map<String, String> env = new HashMap<String, String>();
        env.put("RACERPC_NACOS_ADDR", address);
        env.put("RACERPC_NACOS_NAMESPACE", nullToEmpty(namespace));
        env.put("RACERPC_NACOS_GROUP", group);
        env.put("RACERPC_NACOS_CLUSTER", cluster);
        env.put("RACERPC_NACOS_RUN_ID", runId);
        // Go SDK 默认把缓存/日志写到 $HOME/nacos；相对路径落在本次运行的 target 目录下。
        env.put("RACERPC_NACOS_LOG_DIR", new File(workDir, "nacos/log").getPath());
        env.put("RACERPC_NACOS_CACHE_DIR", new File(workDir, "nacos/cache").getPath());
        String username = credential("RACERPC_NACOS_USERNAME");
        if (!isBlank(username)) {
            env.put("RACERPC_NACOS_USERNAME", username);
            env.put("RACERPC_NACOS_PASSWORD", credential("RACERPC_NACOS_PASSWORD"));
        }
        return env;
    }

    private List<String> runtimeCommand(String sdk) {
        File root = projectRoot();
        if ("go".equals(sdk)) {
            File binary = new File(root, "racerpc-go/build/racerpc-nacos-smoke");
            assertTrue("missing " + binary + "\nbuild it with: cd racerpc-go && "
                    + "go build -tags nacos -o build/racerpc-nacos-smoke ./cmd/nacos-smoke", binary.canExecute());
            return new ArrayList<String>(Collections.singletonList(binary.getAbsolutePath()));
        }
        if ("python".equals(sdk)) {
            File python = new File(root, "racerpc-python/.venv/bin/python");
            File script = new File(root, "racerpc-python/cmd/nacos_smoke.py");
            assertTrue("missing " + python + " (create the venv and install nacos-sdk-python)", python.canExecute());
            assertTrue("missing " + script, script.isFile());
            return new ArrayList<String>(Arrays.asList(python.getAbsolutePath(), script.getAbsolutePath()));
        }
        if ("node".equals(sdk)) {
            File script = new File(root, "racerpc-node/cmd/nacos-smoke.js");
            assertTrue("missing " + script, script.isFile());
            return new ArrayList<String>(Arrays.asList("node", script.getAbsolutePath()));
        }
        throw new IllegalArgumentException("unknown sdk " + sdk);
    }

    private void awaitInstances(Registry registry, String serviceKey, int expected, String runId)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        List<InstanceInfo> current = registry.list(serviceKey);
        while (current.size() != expected) {
            if (System.nanoTime() > deadline) {
                fail("timed out waiting for " + expected + " instances, last=" + describe(current));
            }
            Thread.sleep(500);
            current = registry.list(serviceKey);
        }
        for (InstanceInfo instance : current) {
            assertEquals("unexpected run id for " + instance, runId, instance.getMetadata().get("run"));
        }
    }

    private void assertInstance(List<InstanceInfo> instances, String sdk, double weight, String transport) {
        for (InstanceInfo instance : instances) {
            if (sdk.equals(instance.getMetadata().get("sdk"))) {
                assertEquals("weight for sdk " + sdk, weight, instance.getWeight(), 0.001d);
                assertEquals("transportType for sdk " + sdk, transport, instance.getTransportType());
                return;
            }
        }
        fail("sdk " + sdk + " missing from " + describe(instances));
    }

    private RegistryConfig config(String address, String namespace, String group, String cluster,
                                  String username, String password) {
        Map<String, String> extra = new LinkedHashMap<String, String>();
        extra.put("group", group);
        extra.put("cluster", cluster);
        return new RegistryConfig()
                .setType("nacos")
                .setAddress(address)
                .setNamespace(namespace)
                .setUsername(username)
                .setPassword(password)
                .setExtra(extra);
    }

    private static Map<String, String> metadata(String sdk, String runId) {
        Map<String, String> metadata = new HashMap<String, String>();
        metadata.put("sdk", sdk);
        metadata.put("run", runId);
        return metadata;
    }

    private static String describe(List<InstanceInfo> instances) {
        StringBuilder sb = new StringBuilder("[");
        for (InstanceInfo instance : instances) {
            sb.append(instance.address())
                    .append("(sdk=").append(instance.getMetadata().get("sdk"))
                    .append(",w=").append(instance.getWeight())
                    .append(",t=").append(instance.getTransportType()).append(')');
        }
        return sb.append(']').toString();
    }

    private static String join(List<String> items) {
        StringBuilder sb = new StringBuilder();
        for (String item : items) {
            if (sb.length() > 0) {
                sb.append(',');
            }
            sb.append(item);
        }
        return sb.toString();
    }

    private static String address() {
        return setting("racerpc.it.nacos.address", "RACERPC_NACOS_ADDR", "");
    }

    /** 命令行参数优先，其次环境变量。密码类配置只通过环境变量传入。 */
    private static String setting(String property, String env, String fallback) {
        String value = System.getProperty(property);
        if (isBlank(value)) {
            value = System.getenv(env);
        }
        return isBlank(value) ? fallback : value.trim();
    }

    private static String credential(String env) {
        String value = System.getenv(env);
        return value == null ? "" : value.trim();
    }

    private static File projectRoot() {
        String configured = System.getProperty("rpc.project.root");
        if (!isBlank(configured)) {
            return new File(configured).getAbsoluteFile();
        }
        File current = new File(System.getProperty("user.dir", ".")).getAbsoluteFile();
        while (current != null) {
            if (new File(current, "racerpc-go").isDirectory() && new File(current, "racerpc-node").isDirectory()) {
                return current;
            }
            current = current.getParentFile();
        }
        throw new IllegalStateException(
                "cannot locate repo root (racerpc-go + racerpc-node); pass -Drpc.project.root=<repo-root>");
    }

    private static int freePort() throws Exception {
        ServerSocket socket = new ServerSocket(0);
        try {
            return socket.getLocalPort();
        } finally {
            socket.close();
        }
    }

    /** 每个实例分配独立端口，避免复用端口让“重启”看似成功。 */
    private static int newPort() throws Exception {
        return freePort();
    }

    private static boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    /** 长期驻留的 register-hold 子进程：stdin 关闭即注销退出。 */
    private static final class SmokeProcess {

        private final String sdk;
        private final Process process;
        private final BlockingQueue<String> lines = new LinkedBlockingQueue<String>();
        private final StringBuilder transcript = new StringBuilder();
        private final Thread reader;

        private SmokeProcess(String sdk, Process process) {
            this.sdk = sdk;
            this.process = process;
            this.reader = new Thread(new Runnable() {
                @Override
                public void run() {
                    try {
                        BufferedReader in = new BufferedReader(new InputStreamReader(
                                SmokeProcess.this.process.getInputStream(), StandardCharsets.UTF_8));
                        String line;
                        while ((line = in.readLine()) != null) {
                            synchronized (SmokeProcess.this.transcript) {
                                SmokeProcess.this.transcript.append(line).append('\n');
                            }
                            SmokeProcess.this.lines.offer(line);
                        }
                    } catch (Exception ignored) {
                        // 进程结束或流关闭，转录内容已保留
                    }
                }
            }, "nacos-smoke-" + sdk);
            this.reader.setDaemon(true);
            this.reader.start();
        }

        private void await(String prefix, long timeoutSeconds) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
            while (true) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new AssertionError(sdk + " did not print '" + prefix + "':\n" + transcript());
                }
                String line = lines.poll(remaining, TimeUnit.NANOSECONDS);
                if (line != null && line.startsWith(prefix)) {
                    return;
                }
            }
        }

        private int waitFor(long timeoutSeconds) throws InterruptedException {
            if (!process.waitFor(timeoutSeconds, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                return -1;
            }
            return process.exitValue();
        }

        private void assertContains(String expected) {
            assertTrue("missing '" + expected + "' in " + sdk + " output:\n" + transcript(),
                    transcript().contains(expected));
        }

        private void stop() throws Exception {
            OutputStream stdin = process.getOutputStream();
            stdin.close();
            int exit = waitFor(90);
            assertEquals("stopping " + sdk + " failed:\n" + transcript(), 0, exit);
            assertContains("UNREGISTERED " + sdk);
        }

        private void stopQuietly() {
            try {
                OutputStream stdin = process.getOutputStream();
                stdin.close();
            } catch (Exception ignored) {
                // 进程可能已退出
            }
            try {
                if (!process.waitFor(5, TimeUnit.SECONDS)) {
                    process.destroy();
                    if (!process.waitFor(5, TimeUnit.SECONDS)) {
                        process.destroyForcibly();
                    }
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                process.destroyForcibly();
            }
        }

        private String transcript() {
            synchronized (transcript) {
                return transcript.toString();
            }
        }
    }
}
