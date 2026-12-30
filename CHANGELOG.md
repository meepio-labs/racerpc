# Changelog

本文件记录 RaceRPC 的对外版本变更。版本号遵循语义化版本，Java、Go、Node.js、Python 四套 SDK 使用同一版本号。

## [1.3.0] - 2026-12-30

### Java 客户端连接管理

- `RpcClient` 连接管理重构：按 provider 地址 `ConnectionSlot` + 单地址 singleflight 异步建连，移除全局 `synchronized` 锁；慢/不可达 provider 不再阻塞其它地址的调用。
- 建连异步化：`TransportFactory` 新增 `createClientAsync`（默认实现兼容旧自定义实现）；native 使用 Netty 异步 connect + `CONNECT_TIMEOUT_MILLIS`（`rpc.transport.connect-timeout-ms`，默认 2000ms），gRPC 适配。
- 调用 deadline：`timeoutMillis` 从调用入口开始计时，覆盖等待建连、等待 pending 名额与等待响应；建连超时/等待超时统一返回 `TIMEOUT`。
- pending 限流：默认满额立即 `LIMIT`；`rpc.client.pending-wait-ms > 0` 时启用有界等待队列（`rpc.client.wait-queue-capacity`），等待计入 deadline，超时返回 `TIMEOUT`（与 `LIMIT` 区分）。
- 断线重连：指数退避 + jitter（`rpc.client.reconnect-base-ms` / `reconnect-max-ms` / `reconnect-jitter-ms`），避免重连风暴。
- 启动预热：`RpcClient.warmup(...)`、`RegistryDiscovery.prewarm(...)`；Spring Boot Starter 新增 `RpcWarmupRunner`（`rpc.consumer.warmup.*`，默认异步执行、不阻塞启动）、`RpcWarmupStatus`、`RpcWarmupHealthIndicator`（`health-gate=true` 时预热未完成 readiness DOWN）。
- 实例快照联动：`RpcClient.onServiceView(...)`，注册中心实例上下线/权重变更时新增地址预热、下线地址优雅关闭（无在途连接立即关闭，有在途宽限 `rpc.client.orphan-grace-ms` 后关闭）、地址不变只刷新元数据不重连。
- `RpcServer.lookup` 重载匹配修复：按 `methodName + parameterTypeNames` 精确匹配；无类型/未命中时仅唯一同名方法回退，多候选返回 `BAD_REQUEST`。
- 客户端连接指标：`rpc_client_connect_total`、`rpc_client_connect_duration_seconds`、`rpc_client_connect_timeout_total`、`rpc_client_connections`、`rpc_client_pending`、`rpc_client_waiters`、`rpc_client_timeout_total{stage}`、`rpc_client_queue_rejected_total`、`rpc_client_warmup_total`、`rpc_client_warmup_duration_seconds`。

### SDK

- Java `com.meepio.middleware:*` 1.3.0
- Go `github.com/meepio-labs/racerpc/racerpc-go` v1.3.0
- Node.js `racerpc-node` 1.3.0
- Python `racerpc-python` 1.3.0


## [1.2.0] - 2026-12-28

### 服务发现

- 新增 Weaver 注册中心适配模块 `racerpc-registry-weaver`（Java）：`rpc.registry.type=weaver`，支持完整快照订阅与缓存兜底。
- `rpc.registry.consistencyLevel` 正式接线到 Provider 注册：`AP`（默认）使用 Weaver 临时实例，`CP` 使用 Weaver CP 持久实例；CP 需 Weaver Server 启用 CP 控制面，支持显式注销与持久实例合并视图。
- 适配 Weaver `0.3.0` 服务键三元组 `(namespace, group, serviceName)` 与实例级 `cluster` 属性：`InstanceInfo` 新增 `cluster`，注册时写入 Weaver 实例属性（未指定回落到 `rpc.registry.extra.cluster`，默认 `default`），消费快照时回填 `InstanceInfo.cluster`；group 仍是 `group/interface:version` 中的别名隔离维度。
- `racerpc-registry-weaver` 依赖 `com.meepio.middleware:weaver-sdk:0.3.0`。

### SDK

- Java `com.meepio.middleware:*` 1.2.0
- Go `github.com/meepio-labs/racerpc/racerpc-go` v1.2.0
- Node.js `racerpc-node` 1.2.0
- Python `racerpc-python` 1.2.0


## [1.1.0] - 2026-12-25

1.0.0 之后的第二版，重点补齐跨语言一致的生产化能力：协议健壮性、流式背压与隔离、注册中心覆盖、认证与 TLS、治理语义对齐、可观测性。

### 协议与传输

- RACE 帧支持 GZIP 正文压缩，只压缩 body，attachments 保持明文；压缩后体积不减小自动回退 NONE，默认关闭。
- 四端统一头部校验，非法 magic、版本、压缩标识与超长长度直接判协议错误并关闭连接；未知帧类型按头部长度跳过并告警，支持滚动升级期间新旧实例混跑。
- Java 新增 native RACE 的 client-streaming 与双向流，四端流式 API 对齐。
- 四端流式写入背压：Java 按 Netty 出站水位等待，Go/Python/Python Server 设置单帧写超时，Node.js 使用有界缓冲；写失败转 `NETWORK`，不再补发正常 `STREAM_CLOSE`。
- 客户端单连接待响应上限对齐 Java，编码失败时释放已占用的槽位。
- Provider 的 unary 响应超过帧上限时回 `SERIALIZE`，不再写半帧。

### 服务发现

- Java Consumer 首次解析服务键时订阅注册中心并缓存实例快照，注册中心推送变更时刷新，RPC 调用不再逐次查询注册中心；订阅失败降级为直查并每 30 秒重试。
- 新增 ZooKeeper 与 Consul 注册中心适配，Java、Go、Python、Node.js 四端路径布局与节点数据格式一致，可以互相发现。
- 四端注册中心多监听器语义对齐：同一 serviceKey 只保留一份原生订阅、watch 或轮询器，支持精确退订，最后一个监听器移除后才释放原生资源。
- 新增 Nacos 真实环境跨语言验收脚本，覆盖注册、发现、权重、元数据、注销、重启、group 与 namespace 隔离、鉴权失败与 StaticRegistry 兜底。

### 安全

- 四端新增调用方认证与授权，Provider 按服务键与方法名做 ACL 判定。
- Provider 未配置认证时默认告警放行，打开 `require-auth` 后启动直接失败，避免误以为已开启鉴权。
- TLS 覆盖 Java 全部 Provider 入口，修正 native TLS 的服务端主机名校验；Go/Python/Node.js 同样支持单向 TLS 与 mTLS。
- 四端单协议监听器新增入站连接数上限，超限连接立即关闭。

### 治理

- 四端 Provider 新增接口级与方法级在途隔离，方法级优先于接口级；流式请求从 `STREAM_OPEN` 起占用配额，慢流不挤占同进程其他接口。
- 四端 Consumer 的超时、重试、滑动窗口熔断与降级语义对齐，每次重试都受整体 deadline 约束。
- Go/Python/Node.js 新增本地降级（fallback）能力。
- 直连客户端默认开启指数退避重连。
- 生产默认日志等级调整为 WARN 及以上结构化输出到 stderr，可通过 `RACERPC_LOG_LEVEL` 调整。

### 可观测性

- 四端调用上下文与 metadata 透传，跨语言调用可携带调用方标识与自定义标签。
- 四端新增链路追踪钩子；流式调用按“一条流一个 Span”采集，`STREAM_OPEN` 开启，`STREAM_CLOSE`、`STREAM_RST`、超时、取消或断连结束，数据帧只计数。
- Provider 流式准入拒绝在回写 `STREAM_RST` 前生成短 Span，并以拒绝异常结束。
- Prometheus 指标写入失败与 RPC 响应隔离，指标故障不影响业务返回。
- 新增 10 条 SLO 告警规则，覆盖实例存活、错误率、p99 绝对值与漂移、在途请求、准入拒绝、限流、熔断与降级失败。
- 新增跨语言性能基线采集脚本，输出 QPS、p50、p99 与采集元数据，供灰度期 p99 漂移对照。

### 修复

- 四端 bidi 入站队列同时限制条数与字节预算，超限只重置该流并回 `LIMIT`，同连接的 unary、心跳与其他流不受影响。
- 流式 handler 正常返回后框架自动发送 `STREAM_CLOSE`，重复关闭不会多写终止帧。
- 客户端发送 `STREAM_RST` 时把结束原因传导到 Provider sender，Provider 主动取消对应流。
- 修复 Go bidi 会话未按连接隔离导致不同客户端同 `streamId` 串流的问题，断链时取消该连接上的全部流。
- 修复 Node.js Provider 断链后 bidi handler 永久阻塞的问题。
- Python Provider 在客户端半关闭后立即回 `STREAM_CLOSE`，不再让客户端等到本端超时。
- Go Provider 的流式 handler panic 不再导致进程退出，转为 `UNKNOWN: stream handler panic` 并通过 `STREAM_RST` 回传。

### SDK

- Java `com.meepio.middleware:*` 1.1.0
- Go `github.com/meepio-labs/racerpc/racerpc-go` v1.1.0
- Node.js `racerpc-node` 1.1.0
- Python `racerpc-python` 1.1.0

## [1.0.0] - 2026-12-23

首个对外发布版本。Java、Go、Node.js、Python 通过同一套 RACE 线协议互通，任意语言都可以作为 Provider 或 Consumer。

### 协议与传输

- RACE 二进制帧，34 字节定长头，magic `0x52414345`，大端编码。
- Protobuf 序列化，支持 Hessian2 与 JSON 扩展。
- 原生 TCP 长连接，Java 侧基于 Netty，内置粘包半包处理与心跳探活。
- magic 不匹配直接关闭连接，避免错位后错误解析后续帧。
- 帧长度上限统一为 body 10 MiB、attachments 64 KiB，四端解码时校验，超限关闭连接。
- 单向 TLS 与 mTLS，Java、Go、Node.js、Python 均支持。
- 同一 Provider 可同时开放 RACE native、gRPC、Thrift 三种协议端口。

### 服务发现与治理

- 注册中心 SPI，内置 StaticRegistry 与 Nacos 实现。
- 配置中心 SPI，内置 Nacos 与 Apollo 实现。
- 客户端负载均衡：加权随机、轮询、最少活跃、一致性哈希，四语言一致。
- 幂等 failover，仅对 `NETWORK`、`TIMEOUT` 重试，非幂等调用直接失败。
- 服务端方法级并发配额与全局限流，超额请求立即返回 `LIMIT`。
- Sentinel 集成，支持流控、熔断、系统规则（规则来自本地配置）。

### 可观测性

- 结构化日志，统一错误码。
- Prometheus 指标，覆盖方法级成功、失败、耗时与服务端在途请求数。

### SDK

- Java `com.meepio.middleware:*` 1.0.0
- Go `github.com/meepio-labs/racerpc/racerpc-go` v1.0.0
- Node.js `racerpc-node` 1.0.0
- Python `racerpc-python` 1.0.0

