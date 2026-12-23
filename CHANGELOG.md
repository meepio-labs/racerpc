# Changelog

本文件记录 RaceRPC 的对外版本变更。版本号遵循语义化版本，Java、Go、Node.js、Python 四套 SDK 使用同一版本号。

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

