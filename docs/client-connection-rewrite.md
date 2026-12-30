# RaceRPC 客户端连接管理长期改造方案

> 版本：v1.1（M1–M4 已实现）  日期：2026-12-30  
> 范围：Java SDK（`racerpc-java`、`racerpc-transport-native`、`racerpc-transport-grpc`、`racerpc-spring-boot-starter`、`RegistryDiscovery`）  
> 关联文档：`docs/IntegrationGuide.md`、`docs/TRD.md`、`docs/java-backpressure-timeout-design.md`

## 1. 背景

当前 RaceRPC 客户端（`RpcClient`）在首次调用时才与 provider 建立连接：

- Spring 启动阶段，`@RpcReferenced` 只通过 `RpcReferencedBeanPostProcessor` 调用 `ReferFactory.create(...)` 生成动态代理，不发生网络访问；
- 首次调用时，`ReferInvocationHandler.invokeCluster` 调 `RegistryDiscovery.listInstances(serviceKey)`（首次才 `seed()` → `registry.subscribe(...)`），再进入 `RpcClient.sendRequest`；
- `RpcClient.acquire(InstanceInfo, ...)` 按 `instance.address()` 从 `connections` 缓存中取连接；不存在或 `!transport.isActive()` 时调用 `TransportFactory.createClient(instance)` 新建；
- `NativeTransportFactory.createClient` 内调用 `NativeTransport.connect()`，执行 `Bootstrap.connect(...).sync()`（无连接超时）；
- 连接建立后，同一地址的所有请求复用该连接（`requestId` 多路复用），心跳由 `IdleStateHandler` + `NativeHeartbeatHandler` 维持（默认间隔 30s、超时 5s）。

## 2. 问题清单

| # | 现状 | 代码位置 | 影响 |
|---|---|---|---|
| 1 | 启动不建连，首调才建连 | `RpcReferencedBeanPostProcessor.postProcessProperties`；`RpcClient.acquire` | 高 QPS 启动时首波请求集中等待建连 → 延迟/超时尖刺 |
| 2 | `acquire` 是 **全局 `synchronized`**，锁整个 `RpcClient` 单例（所有 serviceKey 共享） | `RpcClient.acquire`（`private synchronized Connection acquire(...)`） | 一个慢/不可达的 provider 建连时，阻塞本 JVM 对所有 provider 的 RPC 调用 |
| 3 | 建连无超时：`b.connect(host, port).sync()` | `NativeTransport.connect()` | 建连可挂到 OS 级 TCP 超时（几十秒），期间全局锁被占用 |
| 4 | 调用超时在 `acquire` 之后才注册：`scheduleTimeout(requestId, timeoutMillis, respFuture)` | `RpcClient.sendRequest` | `timeoutMillis` 兜不住建连等待；调用线程无法靠超时退出 |
| 5 | `RegistryDiscovery` 首次 `listInstances` 才订阅 Weaver | `RegistryDiscovery.listInstances` → `seed()` → `registry.subscribe(...)` | 首调额外承担订阅 + 快照延迟 |
| 6 | 无客户端预热能力（全仓无 warmup / preconnect 实现） | — | 滚动发布/扩容时每个实例首波都要承担冷启动 |
| 7 | 断线重连无退避、无 jitter：`acquire` 发现 `!isActive()` 立即重建 | `RpcClient.acquire` | 多实例同时重启/网络抖动时形成重连风暴 |
| 8 | 无连接层指标 | 现有仅 `rpc_client_requests_total`、`rpc_client_duration_seconds`、`rpc_client_logical_duration_seconds` | 无法观测建连耗时、失败率、连接数 |
| 9 | `RpcServer.lookup` 按方法名匹配第一个（代码注释自述「简化」） | `RpcServer.lookup(RpcRequest)` | 重载方法可能匹配错（顺带修，见 §4.7） |

## 3. 目标与非目标

**目标**

- 建连不阻塞无关调用：去掉全局锁，改为按 provider 地址的 singleflight（同一地址并发调用只发起一次建连）；
- 建连有超时，且受调用 deadline 约束（deadline 从调用入口开始计算）；
- 支持启动预热（可选、异步、带并发上限与 jitter）与 readiness 门控；
- 断线重连使用指数退避 + jitter，避免重连风暴；
- 公共 API 向后兼容（`RpcClient.invoke`、`ReferFactory`、`InvocationOptions`、`Transport` 不变；`TransportFactory` 仅新增 default 方法）；
- 新增连接层指标；
- 顺带修复 `RpcServer.lookup` 的重载匹配问题。

**非目标**

- 不改 RACE 协议；不改 provider 业务流程；
- 本轮不做每地址多连接（保持「每 (客户端, provider 地址) 1 条长连接 + 多路复用」）；
- 不做跨进程连接共享；
- 不做 provider 侧连接数配额改造（仅文档提示运维关注）。

## 4. 详细设计

### 4.1 结构：ClientConnectionManager + ConnectionSlot

在 `racerpc-java` 的 `com.meepio.middleware.rpc.core` 下新增 `ClientConnectionManager`（可拆为独立 package），`RpcClient` 内部持有它；连接信息从 `RpcClient` 的 `connections` 迁移过来：

```java
final class ConnectionSlot {
    final InstanceInfo instance;
    volatile Connection active;                                              // 当前可用连接
    final AtomicReference<CompletableFuture<Connection>> inFlight = new AtomicReference<>();
    volatile long nextAttemptAtNanos;                                        // 重连退避窗口
    final AtomicInteger pending = new AtomicInteger();
}
```

- `RpcClient` 内改为 `ConcurrentHashMap<String, ConnectionSlot> slots`（key = `instance.address()`，与现状一致）；
- 删除 `acquire` 上的 `synchronized`；仅在 `close()` 等生命周期方法保留同步；
- 连接上限仍为 `maxConnections`（默认 256）与每连接 `maxPending`（默认 1024），用 `AtomicInteger openConnections` 计数；
- 状态机：`EMPTY → CONNECTING → ACTIVE → (disconnect) → EMPTY/BACKOFF`。

### 4.2 acquire：按地址 singleflight（无全局锁）

```java
CompletableFuture<Connection> acquire(InstanceInfo instance, long deadlineNanos) {
    ConnectionSlot slot = slots.computeIfAbsent(instance.address(), k -> new ConnectionSlot(instance));
    Connection c = slot.active;
    if (c != null && c.transport.isActive()) {
        return registerPending(slot, c, deadlineNanos);      // 快路径：复用连接
    }
    CompletableFuture<Connection> created = new CompletableFuture<>();
    CompletableFuture<Connection> existing = slot.inFlight.get();
    CompletableFuture<Connection> flight = existing != null ? existing : (slot.inFlight.compareAndSet(null, created) ? created : slot.inFlight.get());
    if (flight == created) {
        long now = System.nanoTime();
        if (now < slot.nextAttemptAtNanos) {                  // 退避窗口内直接失败，不排队
            slot.inFlight.compareAndSet(created, null);
            created.completeExceptionally(new RpcException(RpcErrorCode.NETWORK, "connect backoff"));
        } else {
            connectAsync(slot, created);                      // 见 §4.3
        }
    }
    return awaitWithDeadline(flight, deadlineNanos);          // 等待者各自按剩余 deadline 超时
}
```

要点：

- 同一地址并发 1000 个请求只会触发 1 次建连，其余等待同一个 `CompletableFuture`；
- 任何路径都不持有全局锁，不同地址的建连互不影响；
- 等待者超时只影响自己的 `CompletableFuture`（不会取消底层建连）；建连失败时清除 `inFlight`，下一次调用可重试；
- `maxPending` 超限返回 `RpcErrorCode.LIMIT`（保持现有语义）。

### 4.3 异步建连与连接超时

`TransportFactory` 新增 default 方法（向后兼容自定义/测试实现）：

```java
default CompletableFuture<Transport> createClientAsync(InstanceInfo instance) {
    return CompletableFuture.supplyAsync(() -> createClient(instance), CONNECT_EXECUTOR);
}
```

- `NativeTransportFactory` 覆盖为真正的异步：`Bootstrap.option(ChannelOption.CONNECT_TIMEOUT_MILLIS, connectTimeoutMs)` + `connect(host, port).addListener(...)`，监听器里 `channelFuture.isSuccess()` 决定完成或异常；**不在调用线程 `.sync()`**；
- `NativeTransport` 增加 `attach(Channel)` 或把 channel 传入构造，保留 `connect()`（内部 `createClientAsync` 同步等待）供旧调用方兼容；
- `GrpcTransportFactory` 覆盖 `createClientAsync`：构造 `GrpcTransport` 后直接完成（gRPC `ManagedChannel` 本身懒建连，靠调用 deadline 约束）；
- 新配置 `rpc.transport.connect-timeout-ms`（默认 2000，建议范围 500–5000）；超时统一映射为 `RpcException(RpcErrorCode.TIMEOUT, "connect timeout")`。

### 4.4 调用 deadline 语义

- `RpcClient.invoke(instance, request, ctx, timeoutMillis)` 入口计算 `deadlineNanos = System.nanoTime() + timeoutMillis * 1_000_000L`；
- `acquire(instance, deadlineNanos)` 必须在该 deadline 内完成；剩余时间 ≤ 0 直接 `RpcException(TIMEOUT)`；
- 响应超时改为 `remainingMillis = (deadlineNanos - now) / 1e6`，`scheduleTimeout(requestId, remainingMillis, respFuture)`（复用 `RpcTimers.CLIENT`）；
- Java 8 没有 `CompletableFuture.orTimeout`，用 `RpcTimers.CLIENT` 定时 `completeExceptionally`；
- `InvocationOptions.timeoutMillis` 语义不变（每次 attempt 独立 deadline），cluster 重试/换实例由现有 `ClusterInvoker` 负责；
- 建连超时归类为 `TIMEOUT`，建连拒绝/重置归类为 `NETWORK`。

### 4.5 断线重连与退避

- 连接断开回调：`slot.active = null`，该连接 pending 请求完成 `RpcException(NETWORK)`；
- 下一次 `acquire` 触发 singleflight 重连；
- 退避：`rpc.client.reconnect-base-ms=200`、`rpc.client.reconnect-max-ms=5000`，指数增长 + 0–200ms 随机 jitter；退避期内直接失败（cluster 可换实例）；
- 可选后台主动重连（后续迭代）：对已订阅且最近有流量的地址做定时检查，提前恢复连接；
- 所有网络 IO 移出 `synchronized` 临界区。

### 4.6 启动预热（warmup）

**SDK 层**

- `RegistryDiscovery.prewarm(String serviceKey)`：立即 `subscribe()`（不等首次 `listInstances`），返回当前快照（可能为空）；
- `RpcClient.warmup(Collection<InstanceInfo> instances, int concurrency, long timeoutMs)`：对每个地址调用 `acquire`，并发受 `concurrency` 限制，返回 `WarmupReport{ok, failed, skipped}`；
- 预热失败不影响启动（仅日志 + 指标）；

**Spring Boot starter**

- `RpcReferencedBeanPostProcessor` 记录 `@RpcReferenced` 的 `serviceKey`（去重）；
- `RpcWarmupRunner implements ApplicationListener<ApplicationReadyEvent>`：`prewarm` → 取实例 → `rpcClient.warmup(...)` → 输出日志/指标；
- `WarmupStatus` Bean 记录状态（PENDING / RUNNING / DONE / DEGRADED / FAILED）与统计；
- 可选 `rpcWarmupHealthIndicator`：`rpc.consumer.warmup.health-gate=true` 时，预热未完成返回 DOWN；默认 `false`（不改变存量服务行为），网关等入口服务设置为 `true`；
- 新增配置见 §5。

**与网关集成**

- 网关启动：对 `RouteSnapshot` 中 `upstream.type=racerpc` 的 serviceKey 预热，预热完成前 readiness=DOWN；
- 路由热更新：新出现的 racerpc serviceKey 异步 `warmup`，失败只告警不影响已有路由；
- 网关 RPC 桥接调用仍放 `Schedulers.boundedElastic()` + 信号量隔离 + deadline。

### 4.7 顺带修复：`RpcServer.lookup` 精确匹配重载

现状（`RpcServer.lookup(RpcRequest)`）：

```java
for (Map.Entry<String, ServiceInvoker> e : methods.entrySet()) {
    if (e.getKey().startsWith(request.getMethodName() + "(")) return e.getValue();
}
```

按方法名匹配第一个，重载方法会命中错误实现。改造：

1. 若 `request.getParameterTypeNames()` 非空且长度合法：拼 `methodName + "(" + join(paramTypeNames) + ")"` 精确查 `methods`；
2. 未命中时：按方法名前缀找候选 → 0 个返回 not found；1 个返回该候选（兼容未携带参数类型的跨语言客户端）；多个候选返回明确错误（`BAD_REQUEST`，信息里列出候选签名），不允许猜测；
3. 若 `parameterTypeNames` 为空/缺失：同上走“唯一候选才允许”的回退；
4. 补单测：重载方法精确命中、类型不匹配报错、老客户端不带类型时唯一方法可用、多候选报错。

### 4.8 可观测

沿用现有 `rpc_client_*` 命名：

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `rpc_client_connect_total` | counter | `service, result`（success / fail / timeout） | 建连次数与结果 |
| `rpc_client_connect_duration_seconds` | histogram | `service` | 建连耗时 |
| `rpc_client_acquire_wait_seconds` | histogram | `service` | 等连接（含 singleflight 等待）耗时 |
| `rpc_client_connections` | gauge | `service` | 当前活跃连接数 |
| `rpc_client_warmup_total` | counter | `service, result` | 预热结果 |

日志：建连开始/成功/失败（地址、耗时、错误码，不含凭证）、warmup 汇总（总数/成功/失败/耗时）。

## 5. 配置项

| 配置 | 默认值 | 说明 |
|---|---|---|
| `rpc.transport.connect-timeout-ms` | `2000` | 单次 TCP（含 TLS 握手）建连超时，超时返回 `TIMEOUT` |
| `rpc.client.max-connections` | `256` | 单个客户端同时缓存的 provider 地址连接数上限，超限淘汰最旧空闲连接 |
| `rpc.client.max-pending-per-connection` | `1024` | 单条连接上同时在途的请求上限，超限返回 `LIMIT` |
| `rpc.client.reconnect-base-ms` | `200` | 断线重连指数退避基数 |
| `rpc.client.reconnect-max-ms` | `5000` | 断线重连指数退避上限 |
| `rpc.client.reconnect-jitter-ms` | `200` | 重连退避随机抖动（0–200ms），防同步重连 |
| `rpc.consumer.warmup.enabled` | `true` | 启动后是否自动预热 `@RpcReferenced` 的 serviceKey |
| `rpc.consumer.warmup.concurrency` | `8` | 预热建连并发上限 |
| `rpc.consumer.warmup.timeout-ms` | `3000` | 单个地址预热超时 |
| `rpc.consumer.warmup.jitter-ms` | `0`（建议网关设 `500`） | 预热开始/每个地址前随机延迟，防多实例同时启动建连风暴 |
| `rpc.consumer.warmup.health-gate` | `false` | 预热未完成是否让 readiness 返回 DOWN（网关设 `true`） |
| `rpc.client.pending-wait-ms` | `0` | 等待 pending 名额的最长时间（0=不等待，立即 `LIMIT`）；>0 时启用有界等待 |
| `rpc.client.wait-queue-capacity` | `1024` | 启用等待时的等待队列容量，满则立即 `LIMIT` |
| `rpc.client.reconcile-interval-ms` | `30000` | 连接与注册中心快照的兜底对账周期 |
| `rpc.client.orphan-grace-ms` | `60000` | 孤儿连接（已不在快照中）的宽限时间，过后关闭 |

## 6. 兼容性与影响面

| 模块 | 改动 |
|---|---|
| `racerpc-java` | `RpcClient` 引入 `ClientConnectionManager`/`ConnectionSlot`；去全局锁；`inFlight` singleflight；deadline 语义；`warmup` API；`TransportFactory` 新增 default `createClientAsync`；新增 `RpcErrorCode` 语义说明 |
| `racerpc-transport-native` | `NativeTransport` 支持异步 attach + `CONNECT_TIMEOUT_MILLIS`；`NativeTransportFactory.createClientAsync` |
| `racerpc-transport-grpc` | 覆写 `createClientAsync`（构造 `GrpcTransport` 即完成） |
| `racerpc-spring-boot-starter` | 新增配置属性、`RpcWarmupRunner`、`WarmupStatus`、可选 `HealthIndicator`；`RpcReferencedBeanPostProcessor` 收集 serviceKey |
| `racerpc-java` registry | `RegistryDiscovery.prewarm` |
| `racerpc-observability` | 新增指标名（复用 `MetricsProvider`） |
| `racerpc-java` core | `RpcServer.lookup` 精确匹配修复 |
| 文档 | 本文件 + `IntegrationGuide.md`、`TRD.md` 补配置与行为说明；版本 `1.3.0` |

**行为变化（写入 Release Note）**

- 首次调用不再串行阻塞整个客户端；慢/不可达 provider 不再影响其它地址的调用；
- 建连有超时（默认 2s），超时返回 `RpcErrorCode.TIMEOUT`，不再无限挂起；
- 启动后默认异步预热（`rpc.consumer.warmup.enabled=true`），`health-gate` 默认关闭；网关显式开启；
- `RpcClient.invoke(...)`、`ReferFactory`、`InvocationOptions`、`Transport` 签名不变。

## 7. 测试方案

- **并发 singleflight**：1000 个线程并发调用同一地址 → 仅 1 次 connect（计数 fake `TransportFactory` 验证）；
- **慢/不可达 provider**：`connect-timeout-ms=200` → 返回 `TIMEOUT`；并发调用另一个可用地址不受影响（验证无全局锁）；
- **deadline**：acquire 等待超时 → `TIMEOUT`；`timeoutMillis=100` 时不会超过 100ms 才发现；
- **断线重连**：手动关闭连接 → 下一次调用重建恰好 1 次；退避窗口内返回 `NETWORK`；jitter 生效可测；
- **warmup**：5 个实例、并发 2、其中一个不可达 → `WarmupReport` 正确；`health-gate` 状态从 PENDING 到 UP/DOWN；
- **lookup 修复**：重载方法精确命中、类型不匹配报错、老客户端无类型时唯一方法可用、多候选报错；
- **回归**：现有 `racerpc-java` / `native` / `grpc` 全部单测；压测对比 QPS、P99、连接数无回退；
- **异常**：建连过程中 provider 消失、TLS 握手失败 → slot 正确释放、可重试。

## 8. 实施里程碑

| 阶段 | 内容 | 预计 |
|---|---|---|
| M1 | `ClientConnectionManager`/`ConnectionSlot` + singleflight + 去全局锁 + deadline 语义 | 1–2 天 |
| M2 | `TransportFactory.createClientAsync` + Native 异步建连/连接超时 + gRPC 适配 + 兼容默认实现 | 1 天 |
| M3 | `RegistryDiscovery.prewarm` + `RpcClient.warmup` + starter 预热 Runner/Status/Health + 配置项 | 1 天 |
| M4 | `RpcServer.lookup` 精确匹配修复 + 指标/日志/文档/压测/发布 1.3.0 | 1 天 |

## 9. 决策记录

| 项 | 结论 |
|---|---|
| 连接超时默认值 | 2000ms（可配 500–5000） |
| 预热默认开关 | starter 默认 `enabled=true`（异步不阻塞启动）；`health-gate` 默认 `false`，网关显式设为 `true` |
| 每地址多连接 | 本轮不做，保留扩展点（`ConnectionSlot` 未来可扩展为连接数组 + 分发策略） |
| `RpcServer.lookup` 修复 | 本轮一起做（见 §4.7） |
| 文档落盘 | 本文件 + `meepio-gateway-auth-design.md` §4.8/§13 同步 |

## 10. 评审补充的风险与对策

### 10.1 异步预热 + 实例变更（Weaver 快照）联动

问题：预热只在启动时做一次，之后 Weaver 推送的实例上线/下线/权重变更不反映到连接上，可能残留已下线实例的连接、新实例没预热、权重变化不生效。

设计：连接管理改为「快照驱动」，不是一次性动作：

- 复用 `RegistryDiscovery` 已有订阅：新增 `addViewListener(serviceKey, Consumer<ServiceViewSnapshot>)`（内部 `registry.subscribe`），把快照变更回调给 `ClientConnectionManager`/`WarmupCoordinator`；
- 快照变化按地址 diff：
  - **新增地址** → 异步预热建连（受 `warmup.concurrency` 与 jitter 约束）；
  - **下线地址** → 从 `slots` 移除并关闭连接（`pending == 0` 立即关；有在途请求则等排空或 `orphan-grace-ms` 后强关，在途请求收到 `NETWORK`）；
  - **地址不变、权重/zone/version 变化** → 只更新 `slot.instance` 元数据，不重建连接（LB 侧自然生效）；
- 地址共享：一个地址可能被多个 serviceKey 引用，slot 记录 `Set<serviceKey>`，全部引用消失才关连接；
- 兜底对账：每 `rpc.client.reconcile-interval-ms`（默认 30s）对比 `slots` 与各 serviceKey 当前快照，清理孤儿连接（防漏通知/重连竞态），宽限 `rpc.client.orphan-grace-ms`（默认 60s）；
- 建连竞态：`connectAsync` 成功时再校验该地址是否仍在当前快照中，不在则立即关闭、不置 `active`；
- 网关侧：路由快照变更后对新 racerpc serviceKey 触发预热，对下线的 serviceKey 调 `invalidate`。

### 10.2 pending 队列：区分「排队限流」与「请求超时」，等待也计时

问题：连接 pending 满时直接抛 `LIMIT` 与超时混在一起，无法区分「被限流拒绝」还是「等待超时」；如果引入等待队列，排队时间不计时会导致堆积请求集体超时雪崩。

设计：

- **错误语义分离**：`RpcErrorCode.LIMIT` = 队列/pending 满导致的**限流拒绝**（fail-fast）；`RpcErrorCode.TIMEOUT` = 超时，指标带 `stage` 区分 `connect` / `queue` / `response`；
- **等待队列（可选，默认关）**：`rpc.client.pending-wait-ms=0` 时保持现有 fail-fast（pending 满直接 `LIMIT`）；配 >0 时启用有界等待（容量 `rpc.client.wait-queue-capacity`，默认 1024）：
  - 等待空名额同样受**调用入口 deadline** 约束（与 §4.4 一致）；
  - 等不到名额（剩余时间 ≤ 0）→ `TIMEOUT(stage=queue)`，同时从队列移除；
  - 队列满 → 立即 `LIMIT`；
  - 连接断开/关闭 → 队列里所有等待者立即失败 `NETWORK`，不逐个等超时；
- **防雪崩**：
  - 所有排队/等待时间都计入 deadline（从 `invoke` 入口开始）；
  - 队列有容量上限、超时即出队；用 `RpcTimers.CLIENT` 调度超时（不持锁）；
  - 失败时批量 `completeExceptionally` 唤醒同队列等待者；
  - 上层配合熔断 + 重试预算，避免重试把队列继续堆高；
  - 指标水位：`rpc_client_pending{service}`、`rpc_client_waiters{service}`、`rpc_client_timeout_total{service,stage}`、`rpc_client_queue_rejected_total{service,reason}`。

### 10.3 重载匹配的签名稳定性

问题：客户端 `toTypeNames` 与 provider `joinTypes` 都用 `Class.getName()`，Java↔Java 稳定；但跨语言 SDK/泛化调用可能传简单名、空类型或不同写法，且类加载差异容易让人误判。

设计：

- **规范**：签名 = `methodName + "(" + join(Class#getName()) + ")"`，JVM binary name 形式（`int`、`java.lang.String`、`[B`、`Outer$Inner`），写进协议契约文档并加 golden 测试；
- **匹配顺序**：
  1. `parameterTypeNames` 存在且长度与参数个数一致 → 精确 key 查找；
  2. 未命中或缺失 → 按方法名找候选：唯一候选使用（兼容老客户端/跨语言）；多个候选 → 抛 `BAD_REQUEST` 并带候选签名，**不猜测**；
  3. 不做隐式包装类转换/猜测（避免 `int` 与 `Integer` 重载歧义）；
- **缓存**：`(serviceKey, signature) → Method` 用 `ConcurrentHashMap` 缓存，`export()` 时失效；
- **契约纪律**：签名变化必须升 `serviceKey` 的 `version`；
- **跨语言**：Go/Python/Node 客户端若需要重载精确匹配，必须发送 `parameterTypeNames`（与 Java `Class.getName()` 同格式）；未发送时按唯一候选回退；
- **测试**：重载精确命中、原始类型/包装类、数组、内部类、缺少类型时唯一回退、多候选报错、跨语言无类型回退。

### 10.4 指标埋点清单（补齐）

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `rpc_client_warmup_total` | counter | `service, result` | 预热成功/失败 |
| `rpc_client_warmup_duration_seconds` | histogram | `service` | 预热耗时 |
| `rpc_client_connect_total` | counter | `service, result`（success/fail/timeout） | 建连结果 |
| `rpc_client_connect_duration_seconds` | histogram | `service` | 建连耗时 |
| `rpc_client_connect_timeout_total` | counter | `service` | 连接超时 |
| `rpc_client_reconnect_total` | counter | `service, result` | 重连次数与结果 |
| `rpc_client_connections` | gauge | `service` | 活跃连接数 |
| `rpc_client_pending` | gauge | `service` | 在途请求水位（pending） |
| `rpc_client_waiters` | gauge | `service` | 等待队列水位 |
| `rpc_client_timeout_total` | counter | `service, stage`（connect/queue/response） | 分阶段超时 |
| `rpc_client_queue_rejected_total` | counter | `service, reason`（limit/timeout） | 队列拒绝/超时 |
| `rpc_client_acquire_wait_seconds` | histogram | `service` | 等连接耗时 |

- 高基数约束：指标**不要打 `address`**（host:port 放日志与 trace），只打 `service`/`method`/`result`/`stage`；
- 日志字段：service、method、address、result、elapsedMs、errorCode、stage；
- 建议告警：预热失败、connect timeout 比例、pending 水位 > 80% 持续 1min、queue rejected 突增、分阶段 timeout 突增。

### 10.5 测试补充（对应以上风险）

- 实例下线：Weaver 快照移除实例后，连接被关闭、不再被选择、不再重连；
- 实例权重/version 变化：连接不重建、slot 元数据更新；
- 孤儿连接对账：模拟漏通知，对账后清理；
- 建连竞态：建连过程中实例下线 → 连接不置 active、立即关闭；
- 等待队列：pending 满 + wait-ms 开启 → 排队请求按 deadline 超时（TIMEOUT stage=queue），队列满 → LIMIT；连接断开 → 等待者批量 NETWORK；
- 签名：重载/数组/原始类型/内部类 golden 测试；多候选报错；
- 指标：各计数器/gauge 在成功/失败/超时路径有埋点（用 fake MetricsProvider 断言）。

## 11. 实施记录（2026-12-30）

- `RpcClient`：按地址 `ConnectionSlot` + singleflight 异步建连（去全局 synchronized）、连接超时、调用 deadline、pending 限流/有界等待队列（LIMIT vs TIMEOUT 分阶段）、退避重连、`warmup`、`onServiceView` 快照联动、指标埋点；
- `TransportFactory.createClientAsync` 默认实现 + `NativeTransportFactory` 异步 connect（`CONNECT_TIMEOUT_MILLIS`）+ `GrpcTransportFactory` 适配；
- `RegistryDiscovery.prewarm` / `addViewListener` / `removeViewListener`；
- `RpcServer.lookup` 精确重载匹配（`methodName + parameterTypeNames`，唯一候选回退，多候选 `BAD_REQUEST`）；
- Starter：`rpc.transport.connect-timeout-ms`、`rpc.client.*`、`rpc.consumer.warmup.*` 配置；`RpcWarmupRunner` / `RpcWarmupStatus` / `RpcWarmupHealthIndicator`；`RpcReferencedBeanPostProcessor` 收集 serviceKey；
- 测试：新增 `ClientConnectionManagementTest`（8 个用例）、`RpcServerLookupTest`（3 个用例）；`racerpc-java` 97 用例、`transport-native` / `grpc` / `governance` / `starter`、`racerpc-example` 88 用例全部通过。
