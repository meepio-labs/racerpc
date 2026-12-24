# Changelog

本文件记录 RaceRPC 的对外版本变更。版本号遵循语义化版本，Java、Go、Node.js、Python 四套 SDK 使用同一版本号。

## [Unreleased]

### 服务发现

- Java Consumer 首次解析服务键时订阅注册中心并缓存实例快照，注册中心推送变更时刷新，RPC 调用不再逐次查询注册中心。
- 订阅失败时降级为每次调用直接查询，并每 30 秒重试订阅；Spring 容器关闭或手动调用 `RegistryDiscovery.close()` 时退订。
- 同一 `Registry` 实例支持多个 Consumer 并行订阅同一服务键；Nacos、ZooKeeper、Consul 与 `StaticRegistry` 复用底层监听资源，并按监听器精确退订，避免关闭一个 Consumer 时误摘其他 Consumer。
- Java、Go、Python、Node.js 四套 SDK 对齐多监听器订阅语义：同一服务键只建立一份原生订阅、watch 或轮询器，事件扇出给全部本地监听器；后加入的监听器立即收到当前快照；最后一个监听器移除后才释放原生资源。`ClusterClient.close()` 只退订自身监听器。

### 可观测性

- 流式调用接入链路追踪：server-streaming 与 bidi/client-streaming 按“一条流一个 Span”采集，`STREAM_OPEN` 开启，`STREAM_CLOSE`、`STREAM_RST`、超时、取消或断连结束。
- 流式 Span 结束时写入 `stream`、`streamRole`、`streamDataFrames`、`serviceKey`、`method` 标签；数据帧只计数，不逐帧上报。
- 四端 Span 新增可选的 `tag(key, value)` 能力（Go 为 `racetrace.Tagger`），未实现时标签静默丢弃，既有 Tracer 无需改动。
- Provider 流式准入拒绝（认证、限流、在途配额、未知方法、执行器饱和等）在回写 `STREAM_RST` 前生成短 Span，并以拒绝异常结束。

### 修复

- Python Provider 在客户端 `STREAM_CLOSE` 半关闭后未回 `STREAM_CLOSE`，导致客户端只能等本端超时才结束流；现在正常关闭后立即回 CLOSE。
- Go Provider 的流式 handler panic 不再导致进程退出，转为 `UNKNOWN: stream handler panic` 并通过 `STREAM_RST` 回传。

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

