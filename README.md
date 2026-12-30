# RaceRPC（飞驿）

RaceRPC 是一个以自研二进制协议 **RACE** 为核心的跨语言 RPC 框架。Java、Go、Node.js 和 Python 都可以作为客户端或服务端，通过 TCP 长连接调用同一份 Protobuf 契约。已有标准 gRPC 或 Thrift 客户端的团队，也可以在 Java Provider 上为同一份业务实现开放对应的协议端口。

## 快速开始

**用 Spring Boot 跑通一次 Hello 调用。** 示例使用 Spring Boot 2.7.18。按 JDK 8 运行时，将 Maven 和 IDE 的项目 JDK 都设为 8，可用 `mvn -version` 和 `java -version` 核对。按 Maven 多模块项目导入根目录的 `pom.xml`，在仓库根目录执行 `mvn -pl racerpc-example -am compile` 生成示例用的 Protobuf 类，然后刷新 Maven 项目。

1. 运行 [ProviderApplication](racerpc-example/src/main/java/com/meepio/middleware/rpc/example/provider/ProviderApplication.java)。默认加载 `provider` 配置，在 **18888** 监听 RACE，发布 `HelloService` 和 `EchoService`。
2. 运行 [ConsumerApplication](racerpc-example/src/main/java/com/meepio/middleware/rpc/example/consumer/ConsumerApplication.java)。默认加载 `consumer` 配置，启动时先调用一次 Provider，并在本机 **18889** 提供 HTTP 入口。
3. 在终端执行下面的命令。请求先到 Consumer 的 HTTP 接口，再通过 RACE 长连接调用 Provider 的 `HelloService.sayHello`。

```sh
curl 'http://127.0.0.1:18889/hello?name=Lin'
```

预期响应为 `{"message":"hello, Lin (from racerpc-provider)"}`。Provider 的 `rpc.transport.port` 决定 RPC 监听端口，Consumer 的 `server.port` 决定 HTTP 端口。如果要改 RPC 端口，给两个进程设置相同的 `DEMO_PROVIDER_PORT`。HTTP 端口可单独用 `DEMO_CONSUMER_PORT` 调整。示例使用进程内的 `StaticRegistry`，Consumer 启动时自行写入 Provider 的本机地址。[Provider 配置](racerpc-example/src/main/resources/application-provider.yml) · [Consumer 配置](racerpc-example/src/main/resources/application-consumer.yml)

**用命令行跑 Protobuf Echo。** 在仓库根目录执行下列命令。这个示例直接通过 RACE 调用 `EchoService.echo`，使用同一个 18888 端口。如果前面启动的 Hello Provider 仍在运行，构建后跳过第二行即可。

```sh
bash racerpc-example/echo.sh build
bash racerpc-example/echo.sh provider   # 终端一，等待 READY 18888
bash racerpc-example/echo.sh client     # 终端二，预期 OK hello|java-server
```

## 一次 RACE 调用如何往返

以两个并发的 `sayHello` 请求为例，它们可以共用一条 TCP 连接，即使服务端先完成第二个请求，调用方也能分别拿到自己的结果。

1. **选实例、选连接。** Java Consumer 代理根据 `group/接口全名:version` 找到服务，按传输协议筛选端点，再由负载均衡选择实例。也可以直接给 `RpcClient` 传入目标地址。客户端按目标地址复用连接，给每个请求分配 `requestId`，在该连接的待响应表中记录对应的 Future。
2. **编码、发送。** 序列化器把方法名、参数等调用信息编码到正文。RACE 编码器按固定顺序写入帧头、正文和附件，Java 原生传输由 Netty 写入 TCP 连接。跨语言调用使用 Protobuf 信封，其中包含服务键、方法名、参数类型名和参数字节。[跨语言信封定义](racerpc-protocol/src/main/proto/rpc/wire.proto)
3. **接收、执行。** Java Provider 的解码器凑齐一帧后，入站 Handler 把当前 Channel 的回写函数绑定到请求。普通请求通过准入检查后进入业务线程池，服务端根据服务键和方法调用已发布的实现。
4. **沿原连接返回。** 服务端创建独立的响应帧，带上原请求的 `requestId` 和回写函数。客户端从收到响应的连接取出对应的 Future，交付返回值或 RPC 异常。不同客户端可以使用相同的 `requestId`。[入站连接绑定](racerpc-transport-native/src/main/java/com/meepio/middleware/rpc/transport/nativec/ServerFrameHandler.java) · [客户端请求匹配](racerpc-java/src/main/java/com/meepio/middleware/rpc/core/RpcClient.java)

### 帧、序列化和流式调用

| 能力 | 实现与使用方式 |
| --- | --- |
| 帧格式与边界 | RACE v1 采用大端编码和 34 字节定长头。头内含魔数 `RACE`、版本、帧类型、序列化与压缩标识、一致性标识、保留位、`streamId`、`requestId`、序号及正文和附件长度。四端编解码器限制单帧正文 **10 MiB**、附件 **64 KiB**，并拒绝非 1 的版本号、未知压缩标识及尚未实现的 SNAPPY。合法半包等待后续字节，非法长度、版本、压缩或魔数触发协议错误。未知帧类型按头部长度跳过并记录 warn，连接继续服务后续请求，用于滚动升级期间的新旧版本混跑。[演进规则](docs/协议演进与兼容.md) |
| 序列化选择 | Java Consumer 默认 `HESSIAN2`，可以通过 `rpc.serialize.type` 选择 `PROTOBUF` 或 `JSON`。Java Provider 按每一帧的 `serializeType` 解码，默认接收三种格式，可用 `rpc.serialize.allowed-types` 限定。四语言互通采用 `PROTOBUF`，双方使用同一份业务 `.proto`，Java 端在 `TypeRegistry` 登记消息类型。Go、Python、Node.js 服务端只实现 `PROTOBUF`，收到其他格式在解析正文前直接回 `SERIALIZE`。 |
| 正文压缩 | RACE v1 支持 NONE 与 GZIP。GZIP 只压缩 body，attachments 始终明文；解压后的 body 同样限制在 **10 MiB**。Java 使用 `rpc.transport.compress.type=gzip` 和 `rpc.transport.compress.min-bytes`，Go、Python、Node.js 在客户端与服务端构造配置中开启。默认关闭，压缩后不减小体积时自动回退 NONE。该配置只作用于 native RACE，gRPC 与 Thrift 入口沿用各自协议。 |
| 调用形态 | 四端均提供一问一答（unary）。Java 用 `exportStream`、`invokeStream` 支持服务端流，用 `exportBidiStream`、`invokeBidiStream` 支持 client-streaming 和双向流；Go、Node.js、Python 也已提供对应的流式 API。RACE 用 `streamId` 关联同一条连接上的流，使用 OPEN、DATA、CLOSE、RST 帧表达生命周期。流式 handler 正常返回后框架自动发送 CLOSE，异常返回发送 RST；业务也可以提前显式关闭，重复关闭不会多写终止帧。Java bidi 当前只支持 native RACE，默认最多并发运行 256 个隔离的 handler 线程。Java 的服务端流与双向流在 native 传输上按 Netty 出站水位做发送背压：缓冲满时先等待，等待超过 `rpc.transport.stream-write-timeout-millis` 或单流排队超过 `rpc.transport.max-stream-pending-bytes` 回 `LIMIT`，异步写失败转 `NETWORK`，两种情况都不再补发正常的 `STREAM_CLOSE`。四端客户端与 Provider 的双向流入站队列默认各 64 条，业务不读取时队列满即回 `LIMIT` 并重置该流，已缓存消息仍可读完，同连接的 unary 与其他流不受影响。Java 可用 `RpcClient.setStreamRecvQueue` 与 `RpcServer.setBidiRecvQueue` 调整。 |
| 长连接与心跳 | 四端原生客户端默认在读空闲 **30 秒**后发 PING，等待同一连接上匹配的 PONG，默认 **5 秒**超时。服务端在传输层应答。Java 可通过 `rpc.transport.heartbeat-interval-millis` 和 `rpc.transport.heartbeat-timeout-millis`调整。单独测端口的协议往返，可在 `racerpc-go` 中执行 `go run ./cmd/raceping 127.0.0.1:18888`。这个探针覆盖 TCP 和 RACE 心跳处理。 |
| 传输加密 | 四端 native 传输均支持 TLS 与双向认证。Java 使用 `rpc.transport.tls.*` 和 PEM 文件，Go 使用 `client.Config.TLSConfig` 与 `Server.SetTLSConfig`，Python 使用 `racerpc.tls.TlsConfig`，Node.js 向 `Server` 或 `Client` 传入 `tls` 选项。Java Provider 的 gRPC、grpc-standard 与 Thrift 监听端口复用同一份 `rpc.transport.tls.*`，开启后所有监听端口一律要求 TLS。客户端自动重连复用同一 TLS 配置。 |

[帧编解码器](racerpc-protocol/src/main/java/com/meepio/middleware/rpc/protocol/DefaultFrameCodec.java) · [业务 Echo 契约](racerpc-example/src/main/proto/demo/echo.proto) · [raceping](racerpc-go/cmd/raceping)

## 客户端与协议入口

自研应用可以选对应语言的 SDK。已有 IDL 客户端的应用，可以根据下表选择 Java Provider 的监听入口。

| Java Provider 入口 | 客户端如何调用 | 服务端如何暴露 |
| --- | --- | --- |
| `native`（默认） | 四种 RaceRPC SDK，使用 RACE over TCP。Java 网络实现为 Netty | Starter 默认启用，单监听使用 `rpc.transport.type` 和 `rpc.transport.port` |
| `grpc` | 使用 RaceRPC 的 gRPC 传输，调用方需要编解码 RACE 帧 | 引入 `racerpc-transport-grpc`，由通用 gRPC 服务承载帧 |
| `grpc-standard` | 任意语言按业务 `.proto` 生成的标准 gRPC 客户端，可直接调用 unary 方法 | 引入 `racerpc-transport-grpc`，通过 `contracts.grpc-standard.schema` 或 `@GrpcContract` 将描述符映射到 Java 接口 |
| `thrift` | 按业务 `.thrift` 生成的客户端，通过 `TFramedTransport` 搭配 Binary 或 Compact 协议发送同步请求 | 引入 `racerpc-transport-thrift`，用 `@ThriftMethod` 和方法编解码器映射参数与结果 |

同一 Java Provider 可以配置多个监听端口。给示例 Provider 加上启动参数 `--spring.profiles.active=provider,multiprotocol`，`EchoService` 会同时在 **18888（RACE）、50051（标准 gRPC）、9090（Thrift）** 对外服务，`HelloService` 只在 RACE 端口开放。客户端按协议连接对应端口，各监听器共用一个 `RpcServer`、业务实现和实例级治理状态。使用注册中心时，Provider 按每个服务实际开放的协议登记端口。[多协议示例配置](racerpc-example/src/main/resources/application-multiprotocol.yml) · [Thrift 契约](racerpc-example/src/main/thrift/echo.thrift)

### 各语言接入

| SDK | 入口 | 调用与发现 |
| --- | --- | --- |
| [Java](racerpc-java) | Maven 坐标 `com.meepio.middleware:racerpc-java`。Spring Boot 2.7 项目可使用 `com.meepio.middleware:racerpc-spring-boot-starter` | Starter 用 `@RpcService` 导出、`@RpcReferenced` 注入代理。普通 Java 可用 `RpcServer.export/start` 发布，使用 `RpcClient` 直连，或用 `ReferFactory` 建立带服务发现的代理。 |
| [Go](racerpc-go) | 模块路径为 `github.com/meepio-labs/racerpc/racerpc-go`，客户端包为该模块的 `client`。本地接入可在调用方 `go.mod` 中用 `replace` 指向本仓库的 `racerpc-go` 目录 | 提供客户端、服务端、流式调用和集群客户端。注册适配包括 Static、Nacos 和 Consul，Nacos 使用 `-tags nacos` 编译，Consul 只依赖标准库；Provider 可绑定 Registry，启动成功后注册，停机摘流后注销。 |
| [Node.js](racerpc-node) | 在仓库根目录执行 `npm install ./racerpc-node`，通过 `require('racerpc-node')` 获取 `Client`、`Server`、`ClusterClient`、`StaticRegistry`、`NacosRegistry`、`ConsulRegistry`、`callWithGovernance`、`TokenBucketRateLimiter` | 支持地址直连、unary 和流式调用、断线重连，以及 Static/Nacos/Consul 注册中心。Nacos 与 Consul 适配直接使用 OpenAPI，无额外运行时依赖；Provider 启动成功后注册，停机先摘流和注销再排空。Provider 默认限制 1024 个在途请求，handler 默认 10 秒超时，可分别通过 `Server.setMaxInflight` 与 `Server.setHandlerTimeout` 调整；`Server.setServiceMaxInflight` 与 `Server.setMethodMaxInflight` 可再按服务和方法收窄 unary 并发。双向流入站队列默认 64 条，`Client.setStreamRecvQueue` 与 `Server.setBidiRecvQueue` 可调。`callTimeoutMs` 控制单次调用的等待上限。`callWithGovernance` 提供超时、重试和滑动窗口熔断，令牌桶可接到 `Server.setRateLimiter`。 |
| [Python](racerpc-python) | 在虚拟环境中执行 `python -m pip install ./racerpc-python`，客户端入口为 `from racerpc.client import Client` | 提供基于 socket 的客户端、服务端、流式调用和集群客户端，包含 Static、Nacos 和 Consul 注册适配；Provider 启动成功后注册，停机摘流后注销。 |

Go、Python 和 Node.js 的直连客户端默认在异常断链后按指数退避自动重连，初始退避 100ms，最长 30s。主动 `Close` 不会触发重连。需要关闭时，Go 设置 `client.Config{DisableAutoReconnect: true}`，Python 传 `auto_reconnect=False`，Node.js 传 `autoReconnect: false`。

三端默认 logger 将 `warn` 及以上事件以结构化记录写入 stderr，连接失败、重连失败、协议错误、handler panic 和过载拒绝无需额外配置即可见。`RACERPC_LOG_LEVEL=info` 可增加建连与生命周期事件，`error` 可收窄输出，`off` 可关闭。应用仍可通过 Go `SetLogger`、Python `set_logger` 和 Node.js `setLogger` 接入现有日志平台。

Java 模块版本为 `1.3.0`，已发布到 GitHub Packages（`https://maven.pkg.github.com/meepio-labs/racerpc`），按 [发布流程](docs/Release.md) 配好仓库与凭据后可直接引入 `racerpc-bom` 与所需模块；也可以从仓库根目录执行 `mvn install -DskipTests` 安装到本地仓库。需要从 Protobuf 服务定义生成 Java 接口和调用代码时，可使用 `racerpc-codegen-maven-plugin` 的 `generate` 目标。[普通 Java 接入示例](racerpc-example/src/test/java/com/meepio/middleware/rpc/example/RpcIntegrationTest.java) · [代码生成插件](racerpc-codegen-maven-plugin)

Java 产物按 JDK 8 编译，CI 除 JDK 8 全量一致性测试外，还会在 JDK 17 运行时上跑一遍单测。Spring Boot 集成目前是 2.7（`javax`），Spring Boot 3 的 `jakarta` 命名空间尚未适配。

## 服务发现与配置

| 需求 | 接入方式 |
| --- | --- |
| 直连已知地址 | 直接传入 `host:port` 发起 RPC，可独立启动 Provider 和 Consumer。命令行 Echo 的客户端演示了这条路径。 |
| 单进程开发或测试 | Java Starter 默认 `rpc.registry.type=static`。每个进程各自保存实例表，跨进程演示需像 Hello 示例一样显式提供 Provider 地址。 |
| 跨进程服务发现 | Java 按注册中心类型引入 `racerpc-registry-nacos`、`racerpc-registry-zookeeper`、`racerpc-registry-consul` 或 `racerpc-registry-weaver`，设置 `rpc.registry.type` 和 `rpc.registry.address`。其中 Weaver 适配当前仅提供 Java 版本，支持 AP 临时实例（默认）与 CP 持久实例（`rpc.registry.consistencyLevel=CP`，需 Weaver Server 启用 CP 控制面）及完整快照订阅推送，服务键按 `group/interface:version` 解析：group 段（必填非空）写入 Weaver `ServiceKey.group`，`serviceName` 只保留 `interface:version`（剩余 `/` 替换为 `.`），cluster 作为 Weaver 实例属性传递并回填到 `InstanceInfo.cluster`。Go、Python 和 Node.js 可使用各自的 `NacosRegistry`、`ZooKeeperRegistry` 或 `ConsulRegistry`，Consul 适配按 TTL check 续约、轮询健康实例并在查询失败时回退缓存。ZooKeeper 提供 Java、Go、Python 与 Node.js 四端适配，路径布局和节点数据格式一致，可以互相发现。Provider 登记服务键、地址和协议，Consumer 按服务键和协议选址，随后直连 Provider。Java Consumer 首用订阅并缓存实例快照，注册中心推送时刷新，订阅失败自动降级为直查并按 30 秒重试；Go、Python 与 Node.js 的 `ClusterClient` 使用同一模型。四端都支持 group 与 cluster，注销时沿用注册时的临时实例语义。四端集群客户端都支持加权随机、轮询、一致性哈希和最少活跃数；启用 failover 后，只有显式标记为幂等的调用会在 `NETWORK` 或 `TIMEOUT` 时换实例重试。 |
| 接收外部配置 | `ConfigCenter` SPI 独立于注册中心。Nacos 适配器支持读、订阅和发布。Apollo 适配器支持读和订阅，发布走 Apollo 自身的入口。应用可通过监听回调应用配置变更。下文的 Starter 治理规则在进程启动时加载。 |
| 优雅下线 | Java、Go、Python、Node.js Provider 先进入摘流状态并拒绝新请求，再注销已发布的端点，等待在途请求完成或达到排空时限，最后关闭传输层。 |

[注册中心 SPI](racerpc-registry-api) · [Nacos 注册适配](racerpc-registry-nacos) · [ZooKeeper 注册适配](racerpc-registry-zookeeper) · [Consul 注册适配](racerpc-registry-consul) · [Weaver 注册适配](racerpc-registry-weaver) · [Go ZooKeeper](racerpc-go/registry/zookeeper.go) · [Python ZooKeeper](racerpc-python/racerpc/registry/zookeeper.py) · [Node ZooKeeper](racerpc-node/registry/zookeeper.js) · [Go Consul](racerpc-go/registry/consul.go) · [Python Consul](racerpc-python/racerpc/registry/consul.py) · [Node Consul](racerpc-node/registry/consul.js) · [配置中心 SPI](racerpc-config-api)

## 限流、熔断与降级

**Java Provider 控制接纳多少请求，Java Consumer 控制远端失败后如何处理。** 下列配置适用于 unary 调用。

| 生效位置 | 能力与行为 |
| --- | --- |
| Provider 并发与排队 | Java 支持实例、入站连接、接口、方法四个粒度的并发上限，并使用有界业务队列。实例和单连接默认各允许 1024 个在途请求，默认队列容量为 1024。接口与方法配额按需配置。单个协议监听器的入站连接数由 `rpc.transport.max-connections` 控制，默认 10000，超限连接立即关闭。达到任一适用上限或队列已满时快速拒绝。Go、Python 和 Node.js Provider 也支持接口与方法级在途上限，Go 用 `SetServiceMaxInflight`/`SetMethodMaxInflight`，Python 用 `set_service_max_inflight`/`set_method_max_inflight`，Node.js 用 `setServiceMaxInflight`/`setMethodMaxInflight`，与各自的全局在途上限同时生效，方法级优先于接口级。unary 与流式请求共用配额，流从 `STREAM_OPEN` 占用到 handler 结束，慢流不会挤占同进程其他接口。Go Provider 对每一帧写操作默认启用 10 秒写超时，`SetWriteTimeout` 可调整，传 `<=0` 关闭；Python Provider 同样默认 10 秒单帧写超时，用 `set_write_timeout` 调整。超时或写失败后连接直接关闭，慢客户端不会一直占住连接写锁和心跳应答。 |
| Provider 执行超时 | 处理超时可以细化到接口和方法。方法配置优先于接口和实例配置。业务超时后，即使客户端已经收到超时结果，仍在运行的业务也要等到真正结束才释放并发名额。 |
| Provider QPS | 可选模块 `racerpc-governance-sentinel` 通过 `rpc.governance.sentinel.enabled=true` 启用本地接口级、方法级 QPS 规则。原生、标准 gRPC 和 Thrift 入口在同一 Provider 进程内共享同一方法的规则。过载分别映射为 RACE `LIMIT`、gRPC `RESOURCE_EXHAUSTED`、Thrift 带 `LIMIT:` 前缀的应用异常。 |
| Consumer 超时与重试 | Java 客户端限制连接总数（默认 256）和每条连接的待响应数（默认 1024）。Java 代理默认 `failfast`，重试次数为 0。启用 `failover` 并配置重试次数后，仅标记 `@RpcIdempotent` 的方法会在 `NETWORK` 或 `TIMEOUT` 时重试。Go 与 Python 客户端对每一帧写默认启用 10 秒写超时；Go 用 `SetWriteTimeout` 或 `Config.WriteTimeout`，Python 用 `Client(write_timeout=...)` 或 `set_write_timeout` 调整。写超时后连接关闭并触发重连，unary 调用回 `NETWORK`，不会把调用线程永久挂在写操作上。 |
| Consumer 熔断与降级 | Java 同步代理可通过 `rpc.governance.consumer-rules` 为接口或方法配置滑动窗口熔断。达到错误率门槛后在本地短路，冷却后放行一次探测。可用 `fallback-bean` 绑定业务实现的 `RpcFallback`，例如查询超时时返回缓存。熔断统计使用重试结束后的远端结果。 |
| 自定义策略 | `UnaryAdmission` 在服务端入队前检查请求。`UnaryInterceptor` 可观察业务执行、客户端逻辑调用及单次尝试的结果与耗时。`UnaryCallPolicy` 可定制代理调用策略。Spring 项目可直接提供相应类型的 Bean。 |

Go、Node.js 和 Python SDK 的 Consumer 治理包装提供整体超时、重试、滑动窗口熔断和本地降级。熔断状态按进程维护，业务可用服务键或接口与方法组合作为隔离键。只有显式标记幂等的调用才允许重试，默认只重试 `NETWORK` 和 `TIMEOUT`，重试间隔与每次尝试共用整体 deadline。熔断器按一次逻辑调用准入，结束时最多记录一个最终样本，默认只统计最终 `NETWORK`、`TIMEOUT`。降级默认覆盖 `CIRCUIT`、`TIMEOUT`、`NETWORK`，熔断样本先于降级记录，降级自身失败时原样抛出该错误。Go 使用 `CallWithGovernance` 与 `CallOptions{Idempotent, RetryOn, RecordOn, FallbackOn, Fallback}`，Node.js 使用 `callWithGovernance` 与 `CallOptions({ idempotent, retryOn, recordOn, fallbackOn, fallback })`，Python 使用 `call_with_governance` 与对应关键字参数。

例如，查询和导出共用一个 Provider 时，可以给导出方法设两个名额。已接纳的导出在排队和执行期间都占用配额，第三个并发导出可立即收到 `LIMIT`，查询仍可申请剩余的实例名额。

```yaml
rpc:
  governance:
    method-limits:
      - service-key: "default/com.example.OrderService:1.0.0"
        method: exportReport
        max-inflight: 2
```

查询和导出仍然共享业务线程与下游资源。仓库提供混合负载测试，在导出打满时同时检查超额拒绝耗时、查询成功率和查询 P99，可按部署环境调整延迟目标。[慢接口验收与指标说明](monitoring/README.md) · [跨协议配额测试](racerpc-example/src/test/java/com/meepio/middleware/rpc/example/ProviderProtocolsTest.java)

## 认证与授权

认证默认关闭。Provider 设置认证器后，unary 和流式请求都会在限流与业务调用之前完成认证与授权，凭证缺失或非法回 `UNAUTHORIZED`，已认证但权限不足回 `FORBIDDEN`。调用方把凭证放在附件 `authToken`，Provider 认证后返回主体名并用它覆盖附件 `caller`，业务读取到的 `caller` 始终是可信值。

| SDK | Provider 启用 | Consumer 传凭证 |
| --- | --- | --- |
| Java | `RpcServer.setAuthenticator`、`RpcServer.setAccessPolicy`，Spring 中声明 `Authenticator`、`AccessPolicy` Bean 自动装配 | `InvocationContext` 的 `authToken`、`caller` 随调用写入附件 |
| Go | `Server.SetAuthenticator`、`Server.SetAccessPolicy` | `client.Config.Metadata` 或 `Client.SetMetadata` |
| Node.js | `Server.setAuthenticator`、`Server.setAccessPolicy` | `new Client(addr, { metadata })` 或 `Client.setMetadata` |
| Python | `Server.set_authenticator`、`Server.set_access_policy` | `Client(addr, metadata=...)` 或 `Client.set_metadata` |

Java 自带 `StaticTokenAuthenticator` 和 `AclAccessPolicy`，后者支持接口级、方法级规则和 `*` 通配。认证先于路由命中判断，未知方法对未认证调用方也回 `UNAUTHORIZED`。流式请求认证失败回 `STREAM_RST`，不推送业务数据。标准 gRPC 入口把两个错误映射为 `UNAUTHENTICATED` 和 `PERMISSION_DENIED`。[接入示例](docs/IntegrationGuide.md) · [错误码](docs/error-codes.md)

未配置认证器时，四个 SDK 在启动阶段检查一次。默认打 `rpc server starts without authentication` 告警并继续服务；打开强制开关后启动失败。Java 用 `rpc.security.require-auth`，Go 用 `Server.SetRequireAuthentication`，Python 用 `require_auth=True`，Node.js 用 `requireAuth: true`。[配置说明](docs/IntegrationGuide.md)

## 调用上下文与 metadata 透传

`traceId`、`spanId`、`grayTag`、`tenantId` 和任意扩展 key 可以随 RACE attachments 跨语言透传。四端使用相同的 key，Go 客户端调用 Java Provider 时，业务线程读到的就是 Go 侧写入的值。Provider 还能读到框架补充的 `serviceKey`、`methodName`。

| SDK | Consumer 传入 | Provider 读取 |
| --- | --- | --- |
| Java | `InvocationContext.current().setTraceId(...)`、`getExt().put(...)` | `InvocationContext.current()` |
| Go | `rpccontext.WithMetadata(ctx, ...)` 后调用 `CallCtx`、`InvokeStreamCtx` | `RegisterWithContext` 注册的 handler 读取 `ctx` |
| Node.js | `call(..., { context })` 或 `{ metadata }` | handler 最后一个参数，或 `context.current()` |
| Python | `call(..., metadata={...})` | `handle_with_context`，或 `context.current()` |

优先级从低到高为客户端静态 metadata、单次调用上下文、框架写入的路由键。认证开启时 `caller` 固定为 Provider 认证出的主体名。unary 的 `ctx` 带处理超时，流式调用不带 deadline。未知 key 原样保留在 metadata 里，可以承载灰度标签、租户路由或业务扩展字段。[四语言示例](docs/IntegrationGuide.md#调用上下文与-metadata-透传)

## 观测、调试与验证

- **看方法耗时。** Java Starter 设置 `rpc.metrics.enabled=true` 后在默认 `9464` 端口提供 `/metrics`。服务端可查看各方法的在途数、排队耗时和过载拒绝。调用方分别统计逻辑调用与单次尝试，还可查看熔断和降级结果。同机启动两个采集端时，分别配置 `rpc.metrics.port`。[Prometheus 示例配置](monitoring/prometheus.yml) · [Grafana 面板](monitoring/racerpc-methods.json) · [告警规则](monitoring/alerts.yml)
- **跟踪一次调用。** Hello 示例已将 `com.meepio.middleware.rpc.transport.nativec` 的日志级别设为 `DEBUG`。RACE 附件透传 `traceId`、`spanId`。Java Starter 用 `rpc.trace.type` 选择 `TraceProvider`（默认 `noop`，可设为 `skywalking`），Consumer 侧由 `TracingClusterInvoker` 透传上下文，Provider 侧 Span 覆盖 handler 与准入拒绝；Go/Python/Node 分别通过 `Config.Tracer`、`tracer=`、`opts.tracer` 注入 Span 开始/结束钩子。未接 APM 时框架仍生成并透传 `traceId`，钩子抛错会被隔离，不影响调用结果。[追踪钩子说明](docs/链路追踪.md) · [Java 实现](racerpc-governance/src/main/java/com/meepio/middleware/rpc/governance/trace/TracingClusterInvoker.java) · [RPC 错误码](docs/error-codes.md)
- **验证跨语言互通。** 在仓库根目录运行 `bash ci/conformance.sh`。脚本构建 Go 互通测试程序，准备 Node.js 和 Python 依赖，运行各 SDK 单测和 Maven 集成测试。Java 分别与 Go、Node.js、Python 的双向 unary 调用有独立测试。[验证脚本](ci/conformance.sh) · [集成测试目录](racerpc-example/src/test/java/com/meepio/middleware/rpc/example)
- **采压测基线。** 在目标机型上运行 `bash ci/benchmark-baseline.sh --langs all`，每语言输出 QPS、p50、p99 与错误数，产物落在 `build/benchmark/<时间>/`。[口径与阈值换算](docs/性能基线.md)
- **接就绪探针。** Provider 端口绑定完成且未进入摘流时才视为可接流量。Java 暴露 `RpcServer.readiness()` 与 `rpc_server_ready` 指标，Spring Boot 有 actuator 时自动注册 `RpcHealthIndicator`，K8s 可直接探测 `/actuator/health/readiness`；Go/Python/Node 分别调 `Readiness()` / `readiness()` / `readiness()` 拿同一份快照，自己挂 `/readyz`。[使用说明](docs/就绪探针.md)
- **验证真实 Nacos 联通。** 设置 `RACERPC_NACOS_ADDR`、`RACERPC_NACOS_NAMESPACE`、`RACERPC_NACOS_GROUP` 后运行 `bash ci/nacos-smoke.sh`。脚本让 Java、Go、Python、Node 四种 SDK 在同一 group 下互相发现，覆盖注销、重启、权重、metadata、group 隔离和鉴权失败，并解析 surefire 报告确认用例真的执行过。[验收说明](docs/NacosAcceptance.md)
- **本地浏览接入指南。** 在仓库根目录运行 `python3 -m http.server 8000 --bind 127.0.0.1`，浏览器访问 `http://127.0.0.1:8000/docs/site/`。也可以直接打开 HTML 文件。[网页版接入指南](docs/site/index.html) · [技术手册](docs/IntegrationGuide.md) · [协议与架构设计](docs/TRD.md)

## 许可证

RaceRPC 采用 [Apache License 2.0](LICENSE)。
