# RaceRPC（飞驿） TRD（技术设计文档）

> 版本：v1.0  日期：2026-11-10  作者：Harness 工程师
> 适用范围：首版（第一批）交付 = Java SDK 完整实现 + Spring Boot Starter + 对接文档

---

## 1. 概述

### 1.1 目标
设计并落地一个跨语言 RPC 框架，首版以 Java 为参考实现，后续按同一份协议规范与 SPI 契约扩展 Go / Python / Node.js。

核心能力：
- 自研二进制协议 + gRPC 双栈并存，配置切换
- Protobuf IDL + 自研 plugin 驱动代码生成
- 流式调用（server/client/bidi streaming）
- 注册中心 Registry SPI（默认 Nacos，AP/CP 可选可切可混）
- 配置中心 ConfigCenter SPI（默认 Nacos，可换 Apollo，与 Registry 解耦、分集群部署）
- 治理：路由、负载均衡、容错、限流、熔断、优雅上下线
- 可观测：Trace（默认 SkyWalking）/ Metrics（默认 Prometheus）/ Logging，W3C TraceContext 透传
- Spring Boot Starter 自动装配，注解式接入

### 1.2 非目标
- 首版不做跨语言 SDK（Java 完整后按批次推进 Go/Python/Node）
- 不替代 MQ，不做消息语义
- 不做服务网格 sidecar 模式（框架以 SDK 形式嵌入）

### 1.3 技术栈基线
| 组件 | 版本 | 说明 |
|------|------|------|
| JDK | 8（基线）/ 17（预留） | 多 profile 编译矩阵，CI 同时过 8/17 |
| Spring Boot | 2.7.18 | 最后支持 JDK 8 的 LTS |
| Netty | 4.1.x | 自研协议栈传输 |
| gRPC | 1.5x.x | gRPC 栈传输 |
| Protobuf | 3.2x.x | IDL + 序列化 |
| Nacos | 2.x | Registry + ConfigCenter 默认实现 |
| Apollo | 2.x | ConfigCenter 可选实现 |
| SLF4J + Logback | 1.7 / 1.2 | 日志门面 + 实现 |

### 1.4 一致性约束
- 注册中心 AP/CP：实例列表默认 AP（可用性优先），路由/限流配置默认 CP（强一致）；方法级可覆盖
- 注册中心与配置中心：独立 SPI、独立部署、独立寻址，即使同为 Nacos 也强制分集群
- 协议：自研协议字节序统一大端，帧定义跨语言一致

---

## 2. 总体架构

### 2.1 分层
```
┌──────────────────────────────────────────────────┐
│  业务层（@RpcService / @RpcReferenced 注解）     │
├──────────────────────────────────────────────────┤
│  Spring Boot Starter（自动装配 + BeanPostProc）  │
├──────────────────────────────────────────────────┤
│  Stub 层（IDL 生成：代理 + 序列化 + 流式接口）   │
├──────────────────────────────────────────────────┤
│  核心 Runtime（协议无关）                        │
│  路由│负载均衡│容错│流式管理│限流熔断│Trace      │
├──────────────────────────────────────────────────┤
│  Transport SPI │ Codec SPI                       │
│  ├ NativeTransport/NativeCodec                   │
│  └ GrpcTransport/GrpcCodec                       │
├──────────────────────────────────────────────────┤
│  Registry SPI │ ConfigCenter SPI │ 可观测 SPI    │
│  Nacos/ZK/etcd │ Nacos/Apollo/etcd │ SW/Prom     │
├──────────────────────────────────────────────────┤
│  传输层（Netty / gRPC HTTP2）                    │
└──────────────────────────────────────────────────┘
```

### 2.2 Maven 模块划分
groupId：`com.meepio.middleware`，artifactId 前缀 `rpc-`。

| 模块 | 职责 |
|------|------|
| racerpc-bom | 依赖版本 BOM，统一管理 |
| racerpc-protocol | 协议帧定义、常量、Frame 编解码 |
| racerpc-java | 核心 Runtime：InvocationContext、路由、负载均衡、容错、流式管理、SPI 加载器 |
| racerpc-transport-native | 自研协议栈 Transport+Codec（Netty） |
| racerpc-transport-grpc | gRPC 协议栈 Transport+Codec |
| racerpc-registry-api | Registry SPI + 数据模型 |
| racerpc-registry-nacos | Nacos Registry 适配（AP/CP），独立 NamingService client |
| racerpc-config-api | ConfigCenter SPI |
| racerpc-config-nacos | Nacos ConfigCenter 适配，独立 ConfigService client |
| racerpc-config-apollo | Apollo ConfigCenter 适配 |
| racerpc-governance | 限流、熔断、优雅上下线 |
| racerpc-observability | Trace/Metrics/Logging SPI + SkyWalking/Prometheus 实现 |
| racerpc-codegen | Protobuf 自研 plugin（Maven 插件形式） |
| racerpc-spring-boot-starter | 自动装配、注解、BeanPostProcessor |
| racerpc-example | 示例 Provider/Consumer |

> racerpc-registry-nacos 与 racerpc-config-nacos 是两个独立模块，各自持有独立的 Nacos client 实例（NamingService / ConfigService）、独立连接池、独立线程池，连不同的 Nacos 集群地址。即便逻辑上同一个 Nacos，行为上也完全解耦。

### 2.3 依赖方向
```
racerpc-spring-boot-starter
  ├─ racerpc-java
  ├─ racerpc-transport-native / racerpc-transport-grpc
  ├─ racerpc-registry-nacos
  ├─ racerpc-config-apollo（可选）
  ├─ racerpc-governance
  └─ racerpc-observability

racerpc-java
  ├─ racerpc-protocol
  ├─ racerpc-registry-api
  ├─ racerpc-config-api
  └─ racerpc-observability（仅 SPI 接口）

业务方依赖：racerpc-spring-boot-starter + racerpc-codegen（编译期）
```

---

## 3. 协议设计

### 3.1 自研协议帧（Native Protocol）
RACE v1 采用 34 字节定长头和大端序，随后是 body 和 attachments。

```
偏移  长度  字段              说明
0     4    magic             魔数 0x52414345（ASCII RACE）
4     1    version           协议版本，v1=1
5     1    frameType         帧类型（见 3.2）
6     1    serializeType     序列化算法（1=Protobuf,2=Hessian2,3=JSON）
7     1    compressType      body 压缩算法（0=none,1=gzip,2=snappy 保留）
8     1    consistencyLevel  一致性级别（1=AP,2=CP）
9     1    reserved          保留
10    4    streamId          流式/多路复用关联
14    8    requestId         请求 ID
22    4    sequence          流式分片序号
26    4    bodyLength        body 字节长度
30    4    attachLength      编码后的附件字节长度
34    bodyLength  body       序列化后的业务消息
34+bodyLength  attachLength  attachments（kv，自定义紧凑格式）
```

Java 编解码器要求 0 ≤ bodyLength ≤ 10 MiB，0 ≤ attachLength ≤ 64 KiB。两端逐帧校验。v1 实现 NONE 与 GZIP，SNAPPY 保留并明确拒绝。GZIP 只作用于 body，attachments 始终明文；解压后的 body 也不得超过 10 MiB。压缩无收益时发送端回退 NONE，非法压缩流关闭连接。

### 3.2 帧类型
| 值 | 类型 | 说明 |
|----|------|------|
| 1 | REQUEST | unary 请求 |
| 2 | RESPONSE | unary 响应 |
| 3 | STREAM_OPEN | 流式建立 |
| 4 | STREAM_DATA | 流式数据分片 |
| 5 | STREAM_CLOSE | 流式正常结束 |
| 6 | STREAM_RST | 流式异常取消 |
| 7 | HEARTBEAT_PING | 心跳 |
| 8 | HEARTBEAT_PONG | 心跳响应 |
| 9 | CONTROL | 控制帧（优雅下线通知） |

### 3.3 attachments 格式
紧凑 kv：`[entryCount(2B)] [keyLen(2B) key] [valLen(4B) val] ...`，UTF-8。
承载：traceId、traceSpanId、grayTag、tenantId、authToken、consistencyLevelOverride、timeout 等。

### 3.4 gRPC 栈映射
gRPC 复用 HTTP/2 帧、流控、多路复用。Runtime 层的 `InvocationContext` 在 gRPC 栈映射为 HTTP/2 metadata headers（`x-rpc-*` 前缀）。自研栈映射为 attachments。映射层需 conformance 测试保证双向一致。

### 3.5 协议版本演进
- 新增字段用 reserved 位或 attachments 扩展，不破坏定长头布局
- version 字段做前向兼容：低版本忽略未知帧类型与未知 attachment key

---

## 4. 核心 SPI 契约

> 详细 Java 接口签名见《接口定义》文档（docs/InterfaceDefinition.md），此处列契约要点。

### 4.1 Transport SPI
- `Transport`：send(Frame) / 接收回调 / 流式 stream 生命周期
- `TransportFactory`：按配置创建 Native/Grpc 实现
- 协议无关：只产出/消费统一 Frame

### 4.2 Codec SPI
- `Serializer`：serialize(T)->byte[] / deserialize(byte[],Class)->T，按 serializeType 路由
- `FrameCodec`：Frame<->ByteBuf 编解码，处理粘包

### 4.3 Registry SPI
- `Registry`：register/subscribe/unsubscribe，opts 含 consistencyLevel
- 数据类别默认级别：实例列表 AP、路由配置 CP、限流配置 CP、实例元数据 AP
- 强制本地缓存兜底：注册中心全挂时用缓存继续发现

### 4.4 ConfigCenter SPI
- `ConfigCenter`：getConfig/subscribe/publish，按 dataId+group 寻址
- 与 Registry 完全独立：独立配置项、独立 client、独立部署

### 4.5 Cluster / LoadBalance SPI
- `ClusterInvoker`：Failover/Failfast/Failsafe/Forking
- `LoadBalance`：加权随机（默认）/一致性哈希/最少活跃数，三者均已实现；调用边界通过 `onCallStart`/`onCallEnd` 回调
- 选型：实现按 `type()` 注册进 `LoadBalanceRegistry`，配置或注解的 `load-balance` 在此解析；failover 通过带排除集合的重载方法在重试时换实例
- Router Chain：灰度/分组/同机房路由在前，负载均衡在后

### 4.6 可观测 SPI
- `TraceProvider`：startSpan/inject/extract，W3C TraceContext 格式
- `MetricsProvider`：counter/histogram/gauge
- `LoggingProvider`：MDC 注入 traceId

---

## 5. 流式调用设计

- StreamManager 按 streamId 管理双向队列与背压
- 背压：接收方按窗口 ACK，发送方超窗口暂停（参考 HTTP/2 窗口机制）
- 取消：任一端发 STREAM_RST 立即释放资源
- 超时：流式整体超时 + 单帧空闲超时双控
- 治理兼容：流式调用同样过限流/熔断/trace，按 stream 维度统计

---

## 6. 治理能力

### 6.1 限流
Provider 端令牌桶，方法粒度，配置走 ConfigCenter 动态生效。

### 6.2 熔断
Consumer 端滑动窗口统计错误率/RT，超阈值熔断 + 半恢复探测。

### 6.3 优雅上下线
- 下线：Provider 发 CONTROL 帧通知 Consumer 摘流量 → 拒绝新请求 → 等存量 → 关连接 → 注销
- 上线：注册后延迟接收流量（预热），按权重逐步放量

### 6.4 重试约束
重试必须配超时，默认不超过 2 次，避免重试风暴。

---

## 7. Spring Boot Starter 设计

### 7.1 注解
- `@EnableRpc`：开启 RPC，引入自动装配
- `@RpcService(interface=..., group=..., version=...)`：标记 Provider 实现类
- `@RpcReferenced(group=..., version=..., timeout=..., cluster=...)`：标记 Consumer 引用字段

### 7.2 自动装配
- `RpcAutoConfiguration`：装配 TransportFactory、Registry、ConfigCenter、ClusterInvoker、TraceProvider 等 Bean
- `RpcServiceBeanPostProcessor`：扫描 `@RpcService` 注册 Provider
- `RpcReferencedBeanPostProcessor`：为 `@RpcReferenced` 字段注入代理
- 配置前缀：`rpc.*`（rpc.transport、rpc.registry.*、rpc.config.*、rpc.governance.*）

### 7.3 配置示例
```yaml
rpc:
  application:
    name: fulfillment-service
  transport:
    type: native   # native | grpc
    port: 18888
    server-threads: 0   # 0=cpu*2
  registry:
    type: nacos
    address: 127.0.0.1:8848
    consistency-level: AP   # 实例发现默认 AP
  config:
    type: apollo
    address: http://127.0.0.1:8080
    namespace: racerpc-governance
  governance:
    retry: 2
    timeout: 500ms
    circuit-breaker:
      enabled: true
      error-rate-threshold: 0.5
  trace:
    type: skywalking
```

---

## 8. 安全边界
- 鉴权：attachments 带 authToken，Provider 端校验；mTLS 可选开启
- 方法白名单：服务端只允许 IDL 声明的方法调用，防反射滥用
- 线程隔离：业务线程与 IO 线程隔离，背压防资源耗尽
- 命令安全：框架不执行外部命令，无命令注入面

---

## 9. 可观测性
- Trace：默认 SkyWalking，traceId/spanId 经 attachments 透传，跨服务串联
- Metrics：默认 Prometheus exporter，QPS、RT(P50/P95/P99)、错误率、连接数、线程池水位
- Logging：结构化日志，traceId 注入 MDC
- 慢调用日志：超阈值落明细

---

## 10. 里程碑（首版 Java SDK）
- M1：协议规范 + SPI 接口契约冻结（接口定义文档）
- M2：核心 Runtime + 自研协议栈 + Nacos Registry + Spring Boot Starter，跑通 unary 调用
- M3：gRPC 栈 + 流式 + InvocationContext 双栈映射 + conformance
- M4：Apollo ConfigCenter + 限流熔断 + SkyWalking + 优雅上下线
- M5：示例 + 对接文档 + 压测基线

后续批次：Go SDK → Python/Node SDK → 自研协议栈多语言补齐 → 生产化

---

## 11. 关键风险与缓解
| 风险 | 缓解 |
|------|------|
| 双协议栈维护成本 | Runtime 协议无关，治理逻辑单份；gRPC 栈作为可切换项 |
| InvocationContext 双栈映射不一致 | 映射层 conformance 专项测试 |
| AP/CP 混用理解成本 | 按数据类别默认，方法级覆盖需显式声明并告警 |
| 注册中心单点 | 本地缓存兜底 + 推送失败降级定时拉 |
| JDK 8 基线长期演进 | 多 profile 编译矩阵，避免 8 之后 API，CI 双版本 |

---

## 12. 开放项决策（已确认）
1. groupId 改通用：`com.meepio.middleware`（体现中间件框架定位，非个人命名）。
2. Nacos 拆为 `racerpc-registry-nacos` + `racerpc-config-nacos` 两个模块，各自独立 Nacos client 实例、独立连接，逻辑彻底解耦。
3. 自研协议 magic 数自定：`0x52414345`（ASCII "RACE"），便于抓包识别。
4. 序列化：Protobuf 为默认，Hessian2 保留作为 Java 内部调用的高兼容选项。

> 决策已落实，进入接口定义阶段。
