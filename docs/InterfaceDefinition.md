# RaceRPC（飞驿）接口定义（Interface Definition）

> 配套 TRD v1.0  日期：2026-11-10
> 本文是后续 Java SDK 实现的契约基准。所有模块按本文签名实现，命名/参数/返回类型不可擅自变更，如需变更走 RFC。

包名基线：`com.meepio.middleware.rpc.*`

---

## 1. 协议帧常量（racerpc-protocol 模块）

### 1.1 ProtocolConstants
```java
package com.meepio.middleware.rpc.protocol;

public final class ProtocolConstants {
    public static final int MAGIC = 0x52414345;   // "RACE"
    public static final byte VERSION = 1;
    public static final int HEADER_LENGTH = 32;

    private ProtocolConstants() {}
}
```

### 1.2 FrameType
```java
package com.meepio.middleware.rpc.protocol;

public enum FrameType {
    REQUEST((byte) 1),
    RESPONSE((byte) 2),
    STREAM_OPEN((byte) 3),
    STREAM_DATA((byte) 4),
    STREAM_CLOSE((byte) 5),
    STREAM_RST((byte) 6),
    HEARTBEAT_PING((byte) 7),
    HEARTBEAT_PONG((byte) 8),
    CONTROL((byte) 9);

    private final byte code;
    FrameType(byte code) { this.code = code; }
    public byte code() { return code; }
    public static FrameType of(byte code) { /* 反查 */ }
}
```

### 1.3 SerializeType
```java
package com.meepio.middleware.rpc.protocol;

public enum SerializeType {
    PROTOBUF((byte) 1),
    HESSIAN2((byte) 2),
    JSON((byte) 3);
    // 同上 code / of
}
```

### 1.4 CompressType
```java
package com.meepio.middleware.rpc.protocol;
public enum CompressType {
    NONE((byte) 0),
    GZIP((byte) 1),    // v1 实现，仅作用于 body
    SNAPPY((byte) 2);  // 协议保留，四端未实现，收到即拒绝
}
```

attachments 始终明文。GZIP 解压后的 body 上限为 10 MiB；压缩后不变小或越界时，发送端回退 `NONE`。

### 1.5 ConsistencyLevel
```java
package com.meepio.middleware.rpc.protocol;
public enum ConsistencyLevel {
    AP((byte) 1),   // 可用性优先
    CP((byte) 2);   // 强一致
}
```

### 1.6 ControlAction（CONTROL 帧的子动作）
```java
package com.meepio.middleware.rpc.protocol;
public enum ControlAction {
    SHUTDOWN_NOTICE((byte) 1),   // 优雅下线摘流量
    PREHEAT((byte) 2);           // 预热放量
}
```

---

## 2. 协议帧数据模型（racerpc-protocol）

### 2.1 Frame
```java
package com.meepio.middleware.rpc.protocol;

public class Frame {
    private byte version;
    private FrameType frameType;
    private SerializeType serializeType;
    private CompressType compressType;
    private ConsistencyLevel consistencyLevel;
    private int streamId;
    private long requestId;
    private int sequence;          // 流式分片序号，unary 为 0
    private byte[] body;           // 业务消息序列化字节
    private Map<String, String> attachments;   // 治理元数据 kv
    // getters / setters / builder
}
```

### 2.2 FrameCodec
```java
package com.meepio.middleware.rpc.protocol;

import io.netty.buffer.ByteBuf;

public interface FrameCodec {
    /** Frame 编码为 ByteBuf（含 magic + 定长头 + body + attachments） */
    void encode(Frame frame, ByteBuf out);

    /** 从 ByteBuf 解码出 Frame，长度不足返回 null（半包） */
    Frame decode(ByteBuf in);
}
```

### 2.3 AttachmentsCodec
```java
package com.meepio.middleware.rpc.protocol;
public interface AttachmentsCodec {
    byte[] encode(Map<String, String> attachments);
    Map<String, String> decode(byte[] bytes);
}
```

---

## 3. InvocationContext（racerpc-java，跨协议统一抽象）

治理元数据在 Runtime 层的统一载体。双栈通过 ContextMapper 双向映射。

```java
package com.meepio.middleware.rpc.core;

public class InvocationContext {
    private String traceId;
    private String spanId;
    private String grayTag;
    private String tenantId;
    private String authToken;
    private ConsistencyLevel consistencyLevel;   // 方法级覆盖
    private long timeoutMillis;
    private String serviceKey;     // group/interface:version
    private String methodName;
    private Map<String, String> ext;   // 扩展位
    // 静态工厂 + builder + ThreadLocal 透传
    static InvocationContext current();
    static void current(InvocationContext ctx);
}
```

### ContextMapper（双栈映射）
```java
package com.meepio.middleware.rpc.core;
public interface ContextMapper {
    /** 自研栈：InvocationContext <-> Frame.attachments */
    Map<String, String> toAttachments(InvocationContext ctx);
    InvocationContext fromAttachments(Map<String, String> attachments);

    /** gRPC 栈：InvocationContext <-> metadata headers */
    Metadata toMetadata(InvocationContext ctx);
    InvocationContext fromMetadata(Metadata metadata);
}
```

---

## 4. Transport SPI（racerpc-java，协议无关）

```java
package com.meepio.middleware.rpc.transport;

public interface Transport {
    /** 发送一帧（unary 或流式分片） */
    CompletableFuture<Void> send(Frame frame);

    /** 注册入站帧回调 */
    void onFrame(Consumer<Frame> callback);

    /** 流式：建立 stream，返回 streamId */
    int openStream(InvocationContext ctx);

    /** 流式：关闭 stream */
    void closeStream(int streamId, boolean abnormal);

    boolean isActive();
    void close();
}

public interface TransportServer {
    void bind(int port, Consumer<Frame> onFrame);
    void shutdownGracefully();
}

public interface TransportFactory {
    Transport createClient(InstanceInfo instance);
    TransportServer createServer(int port);
    String type();   // "native" | "grpc"
}
```

---

## 5. Serializer SPI（racerpc-java）

```java
package com.meepio.middleware.rpc.serialize;

public interface Serializer {
    byte[] serialize(Object obj) throws RpcException;
    <T> T deserialize(byte[] bytes, Class<T> clazz) throws RpcException;
    SerializeType type();
}

public interface SerializerFactory {
    Serializer get(SerializeType type);
    void register(Serializer serializer);
}
```

---

## 6. Registry SPI（racerpc-registry-api）

### 6.1 数据模型
```java
package com.meepio.middleware.rpc.registry;

public class InstanceInfo {
    private String serviceKey;       // group/interface:version
    private String host;
    private int port;
    private String transportType;    // native | grpc（实例支持的协议）
    private double weight;   // 默认 1，支持小数
    private Map<String, String> metadata;   // version, idc, gray...
    // getters/setters
}

public class RegisterOptions {
    private ConsistencyLevel consistencyLevel;   // 默认 AP（实例）
    private boolean ephemeral;                   // 临时实例
}

public class SubscribeOptions {
    private ConsistencyLevel consistencyLevel;
}
```

### 6.2 Registry 接口
```java
package com.meepio.middleware.rpc.registry;

public interface Registry {
    void register(InstanceInfo instance, RegisterOptions opts) throws RpcException;
    void unregister(InstanceInfo instance) throws RpcException;
    void subscribe(String serviceKey, SubscribeOptions opts, NotifyListener listener);
    void unsubscribe(String serviceKey);
    List<InstanceInfo> list(String serviceKey);   // 含本地缓存兜底
    void close();
}

public interface NotifyListener {
    void notify(String serviceKey, List<InstanceInfo> instances);
}
```

### 6.3 RegistryFactory
```java
package com.meepio.middleware.rpc.registry;
public interface RegistryFactory {
    Registry create(RegistryConfig config);
    String type();   // nacos | zk | etcd | consul
}
```

### 6.4 数据类别默认级别（Registry 内置约定）
```java
package com.meepio.middleware.rpc.registry;
public final class DataCategory {
    public static final String INSTANCE = "instance";     // AP
    public static final String ROUTE = "route";           // CP（走 ConfigCenter）
    public static final String LIMIT = "limit";           // CP（走 ConfigCenter）
    public static final String INSTANCE_META = "meta";    // AP
}
```

---

## 7. ConfigCenter SPI（racerpc-config-api，与 Registry 解耦）

```java
package com.meepio.middleware.rpc.config;

public interface ConfigCenter {
    String getConfig(String dataId, String group);
    void subscribe(String dataId, String group, ConfigListener listener);
    void publish(String dataId, String group, String content);
    void close();
}

public interface ConfigListener {
    void onChange(String dataId, String group, String newContent);
}

public interface ConfigCenterFactory {
    ConfigCenter create(ConfigCenterConfig config);
    String type();   // nacos | apollo | etcd | custom
}
```

> Registry 与 ConfigCenter 完全独立：独立 SPI、独立 Factory、独立配置项、独立 client。即使都选 Nacos，racerpc-registry-nacos 用 NamingService，racerpc-config-nacos 用 ConfigService，各自独立实例。

---

## 8. Cluster / LoadBalance SPI（racerpc-java）

### 8.1 ClusterInvoker（容错）
```java
package com.meepio.middleware.rpc.cluster;

public interface ClusterInvoker {
    /**
     * @param invokers 候选实例
     * @param invocation 调用上下文 + 实际调用动作
     * @return 调用结果
     */
    CompletableFuture<Object> invoke(List<InstanceInfo> invokers,
                                     Invocation invocation,
                                     InvocationAction action);
    String type();   // failover | failfast | failsafe | forking
}

@FunctionalInterface
public interface InvocationAction {
    CompletableFuture<Object> doInvoke(InstanceInfo instance, Invocation invocation);
}
```

### 8.2 LoadBalance
```java
package com.meepio.middleware.rpc.cluster;
public interface LoadBalance {
    InstanceInfo select(List<InstanceInfo> invokers, Invocation invocation);
    String type();   // random | roundrobin | consistenthash | leastactive
    default void onCallStart(InstanceInfo instance, Invocation invocation) {}  // 调用发出前
    default void onCallEnd(InstanceInfo instance, Invocation invocation) {}    // 响应、失败或超时后
}
```

实现通过 `LoadBalanceRegistry` 按 `type()` 注册，策略名大小写不敏感。`rpc.governance.load-balance`
与 `@RpcReferenced(loadBalance = ...)` 都走这个注册表解析，未知策略名回落默认实现并打 WARN。
不指定策略时使用第一个注册的实现，Spring Starter 把应用自定义 Bean 排在前面，内置
`RoundRobinLoadBalance`、`ConsistentHashLoadBalance` 与 `LeastActiveLoadBalance` 追加在后，因此单个自定义 `LoadBalance` Bean
仍然整体替换默认实现。

框架自带四种实现：

- `RandomLoadBalance`：按实例权重随机，默认策略。权重是 `double`，与 Nacos 的小数权重直接对齐；权重小于等于 0
  的实例在其他实例权重为正时不会被选中，全部实例权重非正时退化为等概率随机。
- `RoundRobinLoadBalance`：按服务键维护独立序号，依次轮询实例列表，与 Go、Python、Node.js 的行为一致。
  序号只存在客户端本地，实例权重不参与轮询，注册中心返回的实例顺序变化会改变后续落点。
- `ConsistentHashLoadBalance`：每实例 160 个虚拟节点，MD5 取前 4 字节成环；请求 key 由方法名、参数类型名和参数
  值组成，参数对象需要稳定的 `toString()`，数组按内容参与哈希；实例权重不参与哈希分布。哈希环按实例地址与权重
  生成快照，实例顺序变化不会重建，实例集合变化时原子替换。
- `LeastActiveLoadBalance`：按“服务 + 方法 + 实例地址”统计客户端本地已发出、未收到响应的调用数，优先选择活跃数最小的
  实例，平票时按权重随机；计数归零后从表中移除。该计数是单客户端视角，多客户端之间不共享。

`onCallStart` / `onCallEnd` 由 Failfast、Failover 在真正发起实例调用前后触发，自定义策略可以借此维护自身的在途状态。

为支持 failover 换实例，接口提供带排除集合的默认方法：

```java
default InstanceInfo select(List<InstanceInfo> invokers,
                            Invocation invocation,
                            Set<String> excludedAddresses)
```

默认实现先按 `address()` 过滤已失败实例再调用两参数版本，候选为空返回 null。failover 在每次逻辑调用内
维护已尝试地址集合，选择失败时回退到不排除的选法；全部实例都失败过后清空集合，允许重新使用。

### 8.3 Router（路由链）
```java
package com.meepio.middleware.rpc.cluster;
public interface Router {
    List<InstanceInfo> route(List<InstanceInfo> invokers, Invocation invocation);
    int order();   // 越小越先执行
}
```

### 8.4 Invocation
```java
package com.meepio.middleware.rpc.cluster;
public class Invocation {
    private String serviceKey;
    private String methodName;
    private Class<?>[] paramTypes;
    private Object[] args;
    private InvocationContext context;
    private boolean streaming;     // 是否流式
    private RpcInvocationOptions options;   // 超时、重试等
}
```

---

## 9. 流式管理（racerpc-java）

```java
package com.meepio.middleware.rpc.stream;

public interface StreamManager {
    /** Provider/Consumer 共用：注册一个流 */
    int registerStream(StreamHandler handler);
    StreamHandler get(int streamId);
    void remove(int streamId);

    /** 背压：通知对端窗口 */
    void updateWindow(int streamId, int windowSize);
}

public interface StreamHandler {
    /** 接收到数据分片 */
    void onData(int sequence, byte[] data);
    /** 流正常结束 */
    void onComplete();
    /** 流异常取消 */
    void onError(Throwable cause);
    /** 流建立 */
    void onOpen(int streamId);
}
```

---

## 10. 治理 SPI（racerpc-governance）

### 10.1 限流 RateLimiter
```java
package com.meepio.middleware.rpc.governance;
public interface RateLimiter {
    boolean tryAcquire(String key, int permits);
    String type();   // tokenbucket
}
```

### 10.2 熔断 CircuitBreaker
```java
package com.meepio.middleware.rpc.governance;
public interface CircuitBreaker {
    boolean allowRequest(String key);
    void onSuccess(String key, long costMs);
    void onError(String key, long costMs, Throwable t);
    String type();   // slidingwindow
}

public enum CircuitState { CLOSED, OPEN, HALF_OPEN; }
```

### 10.3 优雅上下线 LifecycleManager
```java
package com.meepio.middleware.rpc.governance;
public interface LifecycleManager {
    /** Provider 下线流程：摘流量 → 拒新请求 → 等存量 → 注销 */
    void gracefulShutdown(TransportServer server, Registry registry, InstanceInfo self);
    /** Provider 上线预热 */
    void preheat(InstanceInfo self, int warmupSeconds);
}
```

---

## 11. 可观测 SPI（racerpc-observability）

### 11.1 Trace
```java
package com.meepio.middleware.rpc.observation;
public interface TraceProvider {
    TraceSpan startSpan(String name);
    void inject(TraceSpan span, InvocationContext ctx);   // 注入 traceId/spanId
    TraceSpan extract(InvocationContext ctx);
    String type();   // skywalking | zipkin | otlp | noop
}
public interface TraceSpan extends AutoCloseable {
    void tag(String key, String value);
    void record(Throwable t);
    void close();
}
```

### 11.2 Metrics
```java
package com.meepio.middleware.rpc.observation;
public interface MetricsProvider {
    void incrementCounter(String name, Map<String,String> tags);
    void recordHistogram(String name, long value, Map<String,String> tags);
    void setGauge(String name, double value, Map<String,String> tags);
    String type();   // prometheus | noop
}
```

### 11.3 Logging
```java
package com.meepio.middleware.rpc.observation;
public interface LoggingProvider {
    void setupMDC(InvocationContext ctx);
    void clearMDC();
    String type();
}
```

---

## 12. Spring Boot Starter 注解（racerpc-spring-boot-starter）

```java
package com.meepio.middleware.rpc.spring;

@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
public @interface EnableRpc {
    String[] basePackages() default {};
}

@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
public @interface RpcService {
    Class<?> interfaceClass();
    String group() default "default";
    String version() default "1.0.0";
    String transport() default "";   // 空=跟随全局
}

@Target(ElementType.FIELD)
@Retention(RetentionPolicy.RUNTIME)
public @interface RpcReferenced {
    Class<?> interfaceClass();
    String group() default "default";
    String version() default "1.0.0";
    String transport() default "";
    long timeoutMillis() default 0;          // 0=跟随全局
    String cluster() default "";             // failover...
    String loadBalance() default "";         // random...
    int retries() default -1;                // -1=跟随全局
}
```

### 配置属性绑定
```java
package com.meepio.middleware.rpc.spring;
@ConfigurationProperties(prefix = "rpc")
public class RpcProperties {
    private AppProps application;
    private TransportProps transport;
    private RegistryProps registry;
    private ConfigProps config;
    private GovernanceProps governance;
    private TraceProps trace;
    // 内部静态类 + getter/setter
}
```

---

## 13. IDL 定义（Protobuf + 自研 plugin）

### 13.1 治理注解 options.proto（racerpc-codegen）
```proto
syntax = "proto3";
package rpc.middleware.meepio.com;
option java_package = "com.meepio.middleware.rpc.codegen";
option java_multiple_files = true;

import "google/protobuf/descriptor.proto";

extend google.protobuf.MethodOptions {
  optional MethodRule method_rule = 50001;
}

message MethodRule {
  string timeout = 1;            // 例 "500ms"
  int32 retries = 2;
  string cluster = 3;            // failover|failfast|...
  string load_balance = 4;       // random|roundrobin|consistenthash|leastactive
  bool streaming = 5;            // 是否流式
  string consistency_level = 6;  // AP|CP，注册元数据用
}
```

### 13.2 业务 IDL 示例
```proto
syntax = "proto3";
package fulfillment.middleware.meepio.com;
option java_package = "com.meepio.middleware.rpc.example";
option java_multiple_files = true;
import "rpc/options.proto";

service FulfillmentService {
  rpc CreateOrder(OrderReq) returns (OrderResp) {
    option (rpc.middleware.meepio.com.method_rule) = {
      timeout: "500ms"
      retries: 2
      cluster: "FAILOVER"
    };
  }
  rpc TrackOrder(TrackReq) returns (stream TrackEvent) {
    option (rpc.middleware.meepio.com.method_rule) = {
      timeout: "30s"
      streaming: true
    };
  }
}

message OrderReq { string orderId = 1; }
message OrderResp { bool success = 1; string msg = 2; }
message TrackReq { string orderId = 1; }
message TrackEvent { string status = 1; int64 ts = 2; }
```

### 13.3 生成物（racerpc-codegen plugin 产出）
- Provider 接口（含方法签名，带流式 StreamObserver）
- Consumer Stub（动态代理 + 序列化 + InvocationContext 注入）
- MethodRule 元数据类（供 Runtime 读取治理注解）

---

## 14. 异常体系
```java
package com.meepio.middleware.rpc;
public class RpcException extends RuntimeException {
    private final RpcErrorCode code;
    // RpcErrorCode: TIMEOUT / NO_PROVIDER / SERIALIZE / NETWORK / LIMIT / CIRCUIT / BAD_REQUEST / UNAUTHORIZED / FORBIDDEN / UNKNOWN
}
```

---

## 15. SPI 加载机制
```java
package com.meepio.middleware.rpc.extension;
public interface ExtensionFactory {
    <T> T getExtension(Class<T> spiType, String name);
    <T> List<T> getExtensions(Class<T> spiType);
}
```
- 基于 `META-INF/rpc/<spi接口全名>` 文件，格式 `name=实现类全名`
- 启动时扫描，按 name 路由；支持 Spring Bean 注入（Starter 场景优先用 Spring 容器内的 Bean）

---

## 16. 接口冻结说明
本文接口签名一经实现即冻结，变更需走 RFC。后续实现任务按本文逐模块落地，命名严格对齐。
