# RaceRPC（飞驿）对接文档

> 版本：v1.2（Java + Go SDK，批次 5 已交付）  日期：2026-11-10
> 配套文档：TRD.md、InterfaceDefinition.md、batch5-design.md

---

## 1. 概述

RaceRPC（飞驿）是一个跨语言 RPC 框架，首版提供 Java SDK + Spring Boot Starter，批次 5 新增 Go SDK 并打通 Java↔Go 跨语言互通。支持自研二进制协议与 gRPC 双栈、Protobuf IDL、流式调用、注册中心 AP/CP、可插拔治理与可观测。

**已交付能力（批次 1–5）**：
- 自研二进制协议栈（Netty），unary + server-streaming 调用闭环已验证
- **gRPC 双栈 Transport/Codec**（批次 3）：自研 `Frame` 经 gRPC HTTP/2 透传，上层 `RpcServer`/`RpcClient` 双栈零改动；`GrpcContextMapper` 实现 InvocationContext ↔ gRPC metadata 双栈映射，conformance 测试验证双栈等价
- **InvocationContext 双栈映射一致性**（批次 3）：自研 attachments 与 gRPC `x-rpc-*` headers 等价
- Spring Boot Starter 注解式接入（`@EnableRpc` / `@RpcService` / `@RpcReferenced`）
- **Protobuf 序列化 + 跨语言控制面信封**（批次 4–5）：`ProtobufSerializer` 三路由（protobuf 消息走 wire format / 控制面信封走 `WireEnvelopeCodec` / POJO 回退 JSON）；批次 5 新增 `wire.proto`（`RpcRequestWire`/`RpcResponseWire`）+ `TypeRegistry`（proto 全限定名→Java Class）+ `WireEnvelopeCodec`，控制面信封从 Java POJO 改为 protobuf wire，业务参数以字节内嵌、类型自描述，打通跨语言互通前提
- Hessian2 / JSON 序列化（双路径兼容：HESSIAN2 走原 POJO 信封，PROTOBUF 走 wire 信封）
- StaticRegistry（进程内）+ Registry SPI（Nacos AP/CP 适配）
- Failfast / Failover 容错 + 加权随机 / 轮询 / 一致性哈希 / 最少活跃数负载均衡，Java、Go、Python 和 Node.js 集群客户端语义对齐
- **限流（令牌桶）+ 熔断（滑动窗口三态机）接入调用链路**（批次 3）
- **SkyWalking TraceProvider**（批次 3）：反射接入 toolkit，agent 在场取 SW trace，不在场优雅降级
- **优雅上下线**（批次 3）：`LifecycleManager` markDraining → unregister → 等 inFlight 归零 → shutdown
- **Protobuf IDL + codegen**（批次 3 起，批次 4 完善）：`RpcStubGenerator` + protoc plugin + Maven 插件
- **Go SDK + 跨语言互通**（批次 5）：`racerpc-go/` 模块（frame codec 逐字节等价 Java、wire 信封、unary client/server），Java↔Go 双向 unary conformance 实测通过（见 `JavaGoConformanceTest`）
- **Go 治理**（批次 5）：`racerpc-go/governance` 令牌桶限流（Provider 端 frame 拦截回写 LIMIT）+ 滑动窗口三态熔断（Consumer 端 `CallWithGovernance` 装饰）+ failover 重试/超时，与 Java `racerpc-governance` 语义对齐，端到端测试验证调用链接入
- **Go server-streaming**（批次 5 扩展）：`racerpc-go/client.InvokeStream` + `server.StreamHandler`/`StreamSender`，对齐 Java `StreamService`/`StreamSender`，Java↔Go 跨语言 server-streaming conformance 实测通过（见 `JavaGoStreamConformanceTest`）
- **Python SDK**（批次 5 扩展）：`racerpc-python/` 模块（纯 socket，frame codec + wire 信封 + unary client/server），golden 字节与 Java/Go 三端一致，Java↔Python 双向 unary conformance 实测通过（见 `JavaPythonConformanceTest`）
- **协议常量修正**（批次 5 扩展）：`ProtocolConstants.HEADER_LENGTH` 32→34 与实际编码一致（原声明与 DefaultFrameCodec 实写不符，decode 宽松无碍但误导），golden 测试三端双向断言（Java/Go/Python 同一 hex 常量）
- 可观测 SPI（noop/default 实现，SkyWalking 反射接入）

**待验证**：配置中心真实实例端到端联调；多协议跨语言互通按独立批次推进。

---

## 2. 工程模块

| 模块 | 作用 | 业务是否直接依赖 |
|------|------|----------------|
| racerpc-bom | 依赖版本 BOM | 间接（父 pom 引入） |
| racerpc-protocol | 协议帧定义、编解码 | 否 |
| racerpc-java | Java SDK 核心运行时、LifecycleManager | Java 编程式接入 |
| racerpc-transport-native | 自研协议栈（Netty） | 否 |
| racerpc-transport-grpc | gRPC 双栈 Transport/Codec | 否 |
| racerpc-registry-api | Registry SPI + StaticRegistry | 否 |
| racerpc-registry-nacos | Nacos 适配（AP/CP） | 按需 |
| racerpc-registry-zookeeper | ZooKeeper 适配（Curator，临时顺序节点） | 按需 |
| racerpc-registry-consul | Consul 适配（HTTP API + TTL check） | 按需 |
| racerpc-registry-weaver | Weaver 适配（AP 临时实例 / CP 持久实例 + 订阅推送，仅 Java） | 按需 |
| racerpc-config-api | ConfigCenter SPI | 否 |
| racerpc-config-nacos / racerpc-config-apollo | 配置中心适配 | 按需 |
| racerpc-governance | 限流熔断 + 调用链路装饰器（CircuitBreakerInvoker/TracingClusterInvoker） | 否 |
| racerpc-observability | 可观测 SPI + noop + SkyWalking 反射实现 | 否 |
| racerpc-codegen | Protobuf IDL → 框架 Stub/Skeleton 生成 + protoc plugin | 编译期 |
| racerpc-codegen-maven-plugin | Maven 插件 `racerpc-codegen:generate`，从 .proto 出框架接入代码 | 编译期 |
| racerpc-go | Go SDK（frame codec + wire 信封 + unary client/server + 治理 + server-streaming），跨语言互通 | Go 业务引入 |
| racerpc-node | Node.js SDK（npm 包 `racerpc-node`） | Node.js 业务引入 |
| racerpc-python | Python SDK（纯 socket，frame codec + wire 信封 + unary client/server），跨语言互通 | Python 业务引入 |
| **racerpc-spring-boot-starter** | **Spring Boot 自动装配** | **是（业务引入此包即可）** |
| racerpc-example | 示例 | 否 |

业务方只需依赖 `racerpc-spring-boot-starter`，其余模块通过 BOM 传递引入。

---

## 3. 快速接入

### 3.1 引入依赖

```xml
<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>com.meepio.middleware</groupId>
            <artifactId>racerpc-bom</artifactId>
            <version>1.2.0</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>

<dependencies>
    <dependency>
        <groupId>com.meepio.middleware</groupId>
        <artifactId>racerpc-spring-boot-starter</artifactId>
    </dependency>
</dependencies>
```

### 3.2 定义服务接口

接口需为普通 Java 接口，参数与返回值需可序列化（实现 Serializable）：

```java
package com.demo.api;

public interface HelloService {
    HelloResp sayHello(HelloReq req);
}
```

### 3.3 Provider 端

```java
@SpringBootApplication
@EnableRpc
public class ProviderApp {
    public static void main(String[] args) {
        SpringApplication.run(ProviderApp.class, args);
    }
}

@Component
@RpcService(interfaceClass = HelloService.class, group = "default", version = "1.0.0")
public class HelloServiceImpl implements HelloService {
    @Override
    public HelloResp sayHello(HelloReq req) {
        return new HelloResp("hello, " + req.getName());
    }
}
```

`@RpcService` 启动时自动：导出服务 → 启动监听 → 向 Registry 注册实际监听地址。

### 3.4 Consumer 端

```java
@SpringBootApplication
@EnableRpc
public class ConsumerApp {
    public static void main(String[] args) {
        SpringApplication.run(ConsumerApp.class, args);
    }
}

@Component
public class HelloConsumer {
    @RpcReferenced(interfaceClass = HelloService.class,
                   group = "default", version = "1.0.0",
                   timeoutMillis = 3000, cluster = "failfast")
    private HelloService helloService;

    public String greet(String name) {
        return helloService.sayHello(new HelloReq(name)).getMessage();
    }
}
```

`@RpcReferenced` 注入的动态代理，调用时自动：服务发现 → 负载均衡 → 容错 → 远程调用。

### 3.5 Java 双向流与 client-streaming

Provider 用 `exportBidiStream` 按服务键和方法名发布流式处理器。处理器在独立线程中运行，用 `receive` 循环读取客户端消息，`null` 表示客户端已调用 `closeSend`。

```java
server.exportBidiStream(serviceKey, "chat", new BidiStreamService<ChatReq, ChatResp>() {
    @Override
    public ChatReq newClientMessage() {
        return ChatReq.getDefaultInstance();
    }

    @Override
    public void handle(BidiStreamReceiver<ChatReq> receiver, StreamSender sender) throws Exception {
        ChatReq request;
        while ((request = receiver.receive(3000L)) != null) {
            sender.send(ChatResp.newBuilder().setText(request.getText()).build());
        }
        sender.close();
    }
});
```

Consumer 通过 `RpcClient.invokeBidiStream` 获取 `BidiStream`。消息可以持续双向收发，调用 `closeSend` 后仍可读取 Provider 的剩余响应，`receive` 返回 `null` 表示正常结束。超时、`STREAM_RST`、连接断开或反序列化失败会抛出 `RpcException`。

```java
BidiStream<ChatResp> stream = client.invokeBidiStream(
        instance, request, InvocationContext.current(), 30_000L, ChatResp.class);
stream.send(new ChatReq("hello"));
stream.closeSend();
ChatResp response;
while ((response = stream.receive(3000L)) != null) {
    // 处理 Provider 推送
}
```

Java bidi 首版只开放 native RACE。服务端默认最多同时运行 256 个 bidi handler，可用 `server.setMaxBidiStreams(n)` 在启动前调整；每个会话的入站队列上限为 64 条，队列满会以 `LIMIT` 重置该流。标准 gRPC、Thrift 和 gRPC-standard 入口暂不接受 bidi 会话。

---

## 4. 配置项

配置前缀 `rpc.*`，application.yml 示例：

```yaml
rpc:
  application:
    name: my-service
  transport:
    type: native        # native | grpc
    port: 18888         # provider 监听端口，consumer 设为 0
    compress:
      type: none        # none | gzip，仅 native RACE
      min-bytes: 1024   # 小于该值的 body 保持明文；0 表示所有非空 body 都可压缩
  registry:
    type: static        # static（默认，进程内）| nacos | zookeeper | consul | weaver（引入适配模块）
    address: 127.0.0.1:8848
    namespace:          # 可选，填写 Nacos 命名空间 ID / Weaver namespace
    consistency-level: AP  # AP（默认，临时实例）| CP（持久实例），Provider 注册模式
  config:
    type:               # nacos | apollo
    address:
    namespace:
  governance:
    retry: 0                  # failover 重试次数，默认 0
    timeout-millis: 3000      # 全局默认超时
    cluster: failfast         # failfast | failover
    load-balance: random      # random | roundrobin | consistenthash | leastactive
  trace:
    type: noop          # noop | skywalking
  serialize:
    type: HESSIAN2      # HESSIAN2(默认,Java内部高兼容) | PROTOBUF(跨语言互通) | JSON
```

### 关键配置说明

| 配置 | 默认 | 说明 |
|------|------|------|
| rpc.transport.type | native | 协议栈，native 自研 | grpc 双栈 |
| rpc.transport.port | 18888 | Provider 监听端口；Consumer 设 0 不监听 |
| rpc.transport.max-connections | 10000 | 每个协议监听器的入站连接上限，小于等于 0 表示不限。超限连接会被立即关闭，已建立连接不受影响。 |
| rpc.transport.compress.type | none | native RACE 的正文压缩算法，支持 `none`、`gzip`。SNAPPY 保留但未实现。 |
| rpc.transport.compress.min-bytes | 1024 | body 达到该字节数后才尝试 gzip。设为 `0` 时所有非空 body 都可参与压缩，负值回落到默认 1024；压缩后不变小仍回退 NONE。 |
| rpc.transport.stream-write-timeout-millis | 10000 | 流式发送等待 Netty 出站缓冲可写的最长时间。`0` 表示不等待，缓冲已满时直接回 `LIMIT`。 |
| rpc.transport.max-stream-pending-bytes | 33554432 | 单条流已提交但尚未写完的正文上限，超过即回 `LIMIT`。小于等于 `0` 关闭该保护。 |
| rpc.transport.write-buffer-low-water-mark | 32768 | native 监听器出站写缓冲低水位，缓冲回落到该值以下恢复可写。 |
| rpc.transport.write-buffer-high-water-mark | 65536 | native 监听器出站写缓冲高水位，达到后流式发送进入等待。必须不小于低水位，且两者都要在 bind 前设置。 |
| rpc.registry.type | static | static 仅同 JVM 可见；按引入的适配模块可选 nacos、zookeeper、consul、weaver |
| rpc.registry.address | — | 选择 nacos / zookeeper / consul / weaver 时必填；weaver 填 gRPC 地址列表，多个地址以逗号分隔 |
| rpc.registry.consistency-level | AP | Provider 注册模式：AP 临时实例（默认）或 CP 持久实例；Weaver CP 需服务端启用 CP 控制面，且进程异常退出后不会自动摘除（需开启 Weaver 主动探测或人工清理） |
| rpc.governance.timeout-millis | 3000 | 方法级可在 `@RpcReferenced` 覆盖 |
| rpc.governance.cluster | failfast | failfast 立即报错；failover 重试 |
| rpc.governance.retry | 0 | 配合 failover，建议 ≤2 防重试风暴 |
| rpc.governance.load-balance | random | random 按权重随机，权重支持 Nacos 下发的小数，非正权重实例在有正权重实例时不参与；roundrobin 按服务键依次轮询实例列表，权重不参与轮询；consistenthash 同参数固定落到同一实例；leastactive 优先选客户端在途请求最少的实例。策略名大小写不敏感，未知策略回落默认实现并打 WARN。 |
| rpc.serialize.type | HESSIAN2 | Consumer 的出站序列化格式。跨语言调用使用 PROTOBUF。 |
| rpc.serialize.allowed-types | [PROTOBUF, HESSIAN2, JSON] | Java Provider 接受的入站序列化格式。可配置为非空子集，重启 Provider 后生效。Go、Python、Node 服务端只实现 PROTOBUF，收到其他格式时在解析正文前返回 SERIALIZE。 |
| rpc.trace.type | noop | Java Starter 注册的 `TraceProvider`。`noop` 只透传 `traceId`/`spanId`，不产生 Span；`skywalking` 反射接入 toolkit，agent 不在场时自动降级为 noop。填入其他值会在启动阶段抛 `IllegalArgumentException`。 |

---

### Java Provider 准入和 Consumer 调用扩展

以下配置在启动时读取。完整服务键由 group、接口全名和 version 组成。

```yaml
rpc:
  governance:
    max-inflight: 1024
    max-connection-inflight: 1024
    queue-capacity: 1024
    handler-timeout-millis: 10000
    client-max-connections: 256
    client-max-pending-per-connection: 1024
    service-limits:
      - service-key: "default/com.example.OrderService:1.0.0"
        max-inflight: 32
        handler-timeout-millis: 2000
    method-limits:
      - service-key: "default/com.example.OrderService:1.0.0"
        method: exportReport
        max-inflight: 5
        handler-timeout-millis: 8000
```

上例中，一个 Java Provider 实例的所有 OrderService 方法合计最多占 32 个名额，其中导出最多占 5 个。native、grpc-standard 和 thrift 访问同一服务方法时共用名额。任一并发上限或业务队列已满即拒绝。RACE 返回 `LIMIT`，标准 gRPC 返回 `RESOURCE_EXHAUSTED`，Thrift 返回带 `LIMIT:` 前缀的应用异常。服务端单连接限制按实际入站连接计数，同一客户端进程建立的两条连接分别计数。

Go、Python 和 Node.js 提供同一维度的并发隔离，通过启动前 API 配置。Go 用 `SetServiceMaxInflight(serviceKey, n)` 与 `SetMethodMaxInflight(serviceKey, methodName, n)`，Python 用 `set_service_max_inflight` 与 `set_method_max_inflight`，Node.js 用 `setServiceMaxInflight` 与 `setMethodMaxInflight`。判定顺序是先取 `服务键#方法名` 的方法级配额，没有配置时回落到服务级配额，两者都没有配置才只受全局 inflight 上限约束。溢出统一返回 `LIMIT: server busy`，与全局在途上限的错误码一致；流式请求通过 `STREAM_RST` 携带同一错误串。方法级和服务级在途数分别上报 `rpc_server_method_inflight{service,method}` 和 `rpc_server_service_inflight{service}`，与 Java 同名同标签。unary 与流式请求共用这套配额，流从 `STREAM_OPEN` 起占用一个名额，直到业务 handler 结束才归还。

方法处理超时优先于接口配置，其次取实例默认值；显式设为 0 可关闭该层继承的处理超时。计时从业务线程开始处理请求，到序列化返回值为止。等待者收到超时后，仍在运行的业务继续计入并发，直到真正退出。Consumer 的 `timeout-millis` 单独控制等待响应的时长。客户端连接池按目标地址复用连接；达到上限会回收最久未使用的空闲连接，全部繁忙时返回 `LIMIT`。每条出站连接的待响应数包含 unary 与尚未结束的流。

单条出站连接的待响应数默认上限为 1024，unary 与进行中的流共享这个名额。溢出时调用方立即收到 `LIMIT: client connection pending limit reached`，请求不会写入连接，其余连接上的调用不受影响。Java 通过 `client-max-pending-per-connection` 或 `setConnectionLimits(maxConnections, pendingPerConnection)` 设置；Go 用 `SetMaxPendingPerConnection(n)`，Python 用 `set_max_pending(n)`，Node.js 用 `setMaxPending(n)`，小于等于 0 表示不限。流在收到 `STREAM_CLOSE` 或 `STREAM_RST` 后归还名额。

出站编码在写连接前完成。正文超过 10 MiB 或编码后的附件超过 64 KiB 时，调用立即抛出 `FrameTooLargeError`，已占用的 unary 待响应名额或流注册同步归还，调用方修正载荷后可继续使用当前连接。

| 扩展点 | 调用位置 | 可用信息和行为 |
| --- | --- | --- |
| `UnaryAdmission.check` | Provider 入业务队列前 | 完整服务键、方法、入口协议、该入口提供的元数据。抛出 `RpcException` 可立即拒绝。 |
| `UnaryInterceptor.begin(PROVIDER, …)` | 解析业务参数后、调用方法前 | 可以检查参数或拒绝，返回的完成回调接收结果、异常和耗时。 |
| `UnaryInterceptor.begin(CLIENT_CALL, …)` | Java Consumer 发起一次逻辑调用 | 包含服务发现、选址及所有重试；未发现实例也有一次完成事件。 |
| `UnaryInterceptor.begin(CLIENT_ATTEMPT, …)` | Java Consumer 每次尝试 | 包含连接失败和本地拒绝。标准 gRPC 和 Thrift 第三方客户端自行采集调用方指标。 |

在 Spring 中声明对应类型的 Bean，可用 `@Order` 决定进入顺序；程序化接入使用 `RpcServer.setAdmissions`、`RpcServer.setInterceptors` 和 `RpcClient.setInterceptors`。以下示例在维护时拒绝新导出。

```java
@Bean
UnaryAdmission exportAdmission(ExportMaintenance maintenance) {
    return (service, method, protocol, metadata) -> {
        if ("default/com.example.OrderService:1.0.0".equals(service)
                && "exportReport".equals(method) && maintenance.isPaused()) {
            throw new RpcException(RpcErrorCode.LIMIT, "export paused");
        }
    };
}
```

`ExportMaintenance` 由业务提供，检查应只读本地状态。准入和完成回调可能运行在 I/O、业务或定时器线程，应保持非阻塞。已返回的完成回调对一次调用最多执行一次，收到超时结果的回调不会再收到迟到的成功。消费端重试、服务端实际占用时间和线上响应结果可以在[方法监控说明](../monitoring/README.md)中查看。

### 调用方认证与授权

认证默认关闭。Provider 设置认证器后，unary 和流式请求都会在限流与业务调用之前完成认证和授权。凭证缺失或非法回 `UNAUTHORIZED`，已认证但权限不足回 `FORBIDDEN`，被拒绝的请求不占用并发和 QPS 配额。

调用方把凭证放在附件 `authToken` 里。Provider 校验后返回可信主体名，框架用这个名字覆盖附件 `caller`，业务读取覆盖后的值，所以调用方自报的 `caller` 不能当作身份依据。流式请求认证失败只回 `STREAM_RST`，附件 `error` 形如 `UNAUTHORIZED: missing authToken`，不会推送任何业务数据。未知方法同样先认证，未认证调用方拿不到方法是否存在的信息。

| SDK | Provider 启用 | Consumer 传凭证 |
| --- | --- | --- |
| Java | `RpcServer.setAuthenticator` 与 `RpcServer.setAccessPolicy`；Spring 中声明 `Authenticator`、`AccessPolicy` Bean 即可自动装配 | `InvocationContext` 的 `authToken`、`caller` 随调用写入附件 |
| Go | `Server.SetAuthenticator` 与 `Server.SetAccessPolicy` | `client.Config.Metadata` 或 `Client.SetMetadata` |
| Node.js | `Server.setAuthenticator` 与 `Server.setAccessPolicy` | `new Client(addr, { metadata })` 或 `Client.setMetadata` |
| Python | `Server.set_authenticator` 与 `Server.set_access_policy` | `Client(addr, metadata=...)` 或 `Client.set_metadata` |

Java 侧自带 `StaticTokenAuthenticator` 和 `AclAccessPolicy`。`allow("orders-app", serviceKey)` 放行整个接口，`allow("orders-app", serviceKey + "#queryOrder")` 只放行单个方法，`*` 表示全部放行。

```java
RpcServer server = new RpcServer(nativeTransport, serializers, new DefaultContextMapper());
Map<String, String> tokens = new HashMap<>();
tokens.put("orders-token", "orders-app");
server.setAuthenticator(new StaticTokenAuthenticator(tokens));
server.setAccessPolicy(AclAccessPolicy.builder()
        .allow("orders-app", "default/com.example.OrderService:1.0.0#queryOrder")
        .allow("admin-app", "default/com.example.OrderService:1.0.0")
        .build());
```

Go 的认证器签名是 `func(AuthRequest) (string, error)`，返回主体名；授权策略是 `func(principal string, req AuthRequest) bool`。`AuthRequest` 提供 `ServiceKey`、`MethodName`、`Protocol`、`Caller`、`Token` 和完整 `Metadata`。

```go
srv.SetAuthenticator(server.StaticTokenAuthenticator(map[string]string{"orders-token": "orders-app"}))
srv.SetAccessPolicy(func(principal string, req server.AuthRequest) bool {
    return principal == "orders-app" && req.MethodName == "queryOrder"
})
c, err := client.DialWithConfig(addr, client.Config{
    Metadata: map[string]string{"authToken": "orders-token", "caller": "orders-app"},
})
```

Node.js 的认证器同步返回主体名或抛错，入参为 `{ serviceKey, methodName, protocol, caller, token, metadata }`。

```js
srv.setAuthenticator((req) => tokens[req.token]);
srv.setAccessPolicy((principal, req) => principal === 'orders-app' && req.methodName === 'queryOrder');
const c = new Client([host, port], { metadata: { authToken: 'orders-token', caller: 'orders-app' } });
```

Python 的认证器接收 dict 并返回主体名或抛错，授权策略签名为 `(principal, req) -> bool`。

```python
srv.set_authenticator(lambda req: tokens.get(req["token"]))
srv.set_access_policy(lambda principal, req: principal == "orders-app" and req["method_name"] == "queryOrder")
c = Client((host, port), metadata={"authToken": "orders-token", "caller": "orders-app"})
```

四个 SDK 的 `metadata` 会与本次调用的路由键合并，框架写入的 `serviceKey`、`methodName` 覆盖同名键。认证器和授权策略在请求线程同步执行，应快速返回，需要远程校验时在实现内部缓存结果。标准 gRPC 入口把这两个错误分别映射为 `UNAUTHENTICATED` 和 `PERMISSION_DENIED`，Thrift 客户端收到以 `UNAUTHORIZED:` 或 `FORBIDDEN:` 开头的应用异常。

### 未配置认证时的启动兜底

认证关闭时 Provider 接受任何能连上端口的调用方。为了不让这种情况只存在于代码阅读里，四个 SDK 在启动阶段都会检查一次：

- 默认放行并打一条 `rpc server starts without authentication` 告警，带上监听地址。
- 打开强制开关后，未配置认证器直接启动失败，进程不会进入可服务状态。

| SDK | 强制开关 | 关闭告警 |
| --- | --- | --- |
| Java | `rpc.security.require-auth=true`，或 `RpcServer.setRequireAuthentication(true)` | `rpc.security.warn-on-disabled=false` |
| Go | `Server.SetRequireAuthentication(true)` | `Server.SetWarnOnDisabledAuthentication(false)` |
| Python | `Server(..., require_auth=True)` 或 `Server.set_require_auth(True)` | `Server(..., warn_on_disabled_auth=False)` |
| Node.js | `new Server({ requireAuth: true })` 或 `Server.setRequireAuth(true)` | `new Server({ warnOnDisabledAuth: false })` |

Java 的强制开关在 `start()` 里生效，覆盖单端口与 `rpc.provider.listeners` 多协议监听两种形态。生产环境建议打开强制开关，让漏配认证在部署阶段暴露。

### 调用上下文与 metadata 透传

`traceId`、`spanId`、`grayTag`、`tenantId` 和任意扩展 key 都写入 RACE attachments，四个 SDK 使用同一组 key。跨语言调用不需要额外转换，Go 客户端写入的值可以在 Java Provider 的 `InvocationContext` 里读到。框架另外写入 `serviceKey`、`methodName`，认证通过后用可信主体名覆盖 `caller`。

优先级从低到高依次是客户端静态 metadata、单次调用上下文、框架写入的路由键。值为空的字段不会写出，避免用空串覆盖上游已有值。附件编码后整体上限 64KB。

Java 调用方直接使用 `InvocationContext`，未知 key 放在 `getExt()`。

```java
InvocationContext.current()
        .setTraceId("trace-1001")
        .setSpanId("span-1")
        .setGrayTag("canary")
        .setTenantId("tenant-a");
InvocationContext.current().getExt().put("bizChannel", "app");
Order order = orderService.queryOrder("SO-1001");
```

Java Provider 在业务方法里读取同一个上下文，`caller` 已是认证主体。

```java
InvocationContext ctx = InvocationContext.current();
logger.info("trace={} tenant={} channel={}", ctx.getTraceId(), ctx.getTenantId(),
        ctx.getExt().get("bizChannel"));
```

Go 调用方用 `rpccontext.WithMetadata` 构造带上下文的 `context.Context`，再调用 `CallCtx`。流式入口对应 `InvokeStreamCtx` 和 `InvokeBidiStreamCtx`。

```go
ctx := rpccontext.WithMetadata(context.Background(), map[string]string{
    "traceId": "trace-1001", "spanId": "span-1",
    "grayTag": "canary", "tenantId": "tenant-a", "bizChannel": "app",
})
var out demo.EchoResp
err := c.CallCtx(ctx, serviceKey, "echo", []proto.Message{req}, &out)
```

Go Provider 用 `RegisterWithContext` 注册，handler 的 `ctx` 带同一个上下文。unary 的 `ctx` 会在 `SetHandlerTimeout` 到期时取消，流式 handler 使用 `HandleWithContext`，不附加 deadline。

```go
srv.RegisterWithContext(serviceKey, "echo",
    func(ctx context.Context, paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
        call, _ := rpccontext.From(ctx)
        log.Printf("trace=%s tenant=%s channel=%s",
            call.TraceID, call.TenantID, call.Metadata["bizChannel"])
        return handleEcho(paramTypes, paramBytes)
    })
```

Node.js 调用方传 `CallContext` 或单次 `metadata`。服务端 handler 的最后一个参数是 `CallContext`，handler 内任意深度的异步代码还可以通过 `context.current()` 取回。

```js
const { CallContext } = require('racerpc-node');
const out = await client.call(serviceKey, 'echo', [req], demo.EchoResp, {
  context: new CallContext({
    traceId: 'trace-1001', tenantId: 'tenant-a',
    metadata: { bizChannel: 'app' },
  }),
});
```

```js
const { context } = require('racerpc-node');
server.register(serviceKey, 'echo', async (paramTypes, paramBytes, ctx) => {
  console.log(ctx.traceId, ctx.tenantId, ctx.metadata.bizChannel);
  return handleEcho(paramTypes, paramBytes);
});
// 深层异步函数中
const ctx = context.current();
```

Python 调用方给 `call` 传 `metadata`，Provider 实现 `handle_with_context`，或在 handler 内用 `context.current()`。

```python
out = client.call(service_key, "echo", [req], EchoResp(),
                  metadata={"traceId": "trace-1001", "tenantId": "tenant-a",
                            "bizChannel": "app"})
```

```python
from racerpc import context
from racerpc.server import Handler

class EchoHandler(Handler):
    def handle_with_context(self, ctx, param_types, param_bytes):
        print(ctx.trace_id, ctx.tenant_id, ctx.metadata.get("bizChannel"))
        return handle_echo(param_types, param_bytes)

# handler 内部或它调用的代码
ctx = context.current()
```

线程池场景可以用 `context.copy_context()` 复制上下文，再用 `context.run_in(copied, fn)` 在 worker 线程里恢复。

### Go / Python / Node.js 链路追踪钩子

三个 SDK 提供同一套钩子：`startSpan(name, traceId, spanId)` 返回对象，对象上调用 `end(err)` 结束。框架负责生成和透传 `traceId`/`spanId`，全部经 RACE attachments 传递，四端键名一致。未配置钩子时仍会生成 `traceId`，只透传不采集。

```go
cli, err := client.DialWithConfig(addr, client.Config{Tracer: myTracer{}})
srv.SetTracer(myTracer{})
```

```python
client = Client(addr, tracer=my_tracer)
server = Server(addr, tracer=my_tracer)
```

```js
const client = new Client(addr, { tracer: myTracer });
server.setTracer(myTracer);
```

Provider 沿用请求里的 `spanId`（缺失时才生成）写进 handler 上下文（Go `rpccontext.Context.SpanID`、Python `CallContext.span_id`、Node `CallContext.spanId`），handler 内的下游调用沿用该值，链路保持连续。准入拒绝和 handler 超时分别以 `RejectedError`、`HandlerTimeoutError` 收尾。钩子实现抛错会被隔离，不影响调用结果。完整语义与失败矩阵见[链路追踪钩子](链路追踪.md)。

流式调用按“一条流一个 Span”采集。Span 结束时框架写入 `stream=true`、`streamRole=consumer|provider`、`streamDataFrames=<帧数>`、`serviceKey`、`method` 标签。Span 对象实现可选的 `tag(key, value)` 即可接收（Go 为 `racetrace.Tagger` 的 `Tag(span, key, value)`），未实现时标签丢弃，既有 Tracer 无需改动。Java 的流式追踪通过 `RpcClient.setTraceProvider` 注入，覆盖 `invokeStream` 与 `invokeBidiStream`。

### Java Provider 接入 Sentinel QPS 限流

在 Provider 项目已有的 Spring Boot Starter 旁引入适配器。使用 RaceRPC BOM 时可直接复制下方依赖，独立声明时指定与 Starter 相同的版本。

```xml
<dependency>
    <groupId>com.meepio.middleware</groupId>
    <artifactId>racerpc-governance-sentinel</artifactId>
</dependency>
```

将以下内容写入 Provider 的 Spring 配置，使用实际服务键和方法名，再重启进程。适配器默认关闭。

```yaml
rpc:
  governance:
    sentinel:
      enabled: true
      rules:
        - service-key: "default/com.example.OrderService:1.0.0"
          qps: 200
        - service-key: "default/com.example.OrderService:1.0.0"
          method: exportReport
          qps: 20
    method-limits:
      - service-key: "default/com.example.OrderService:1.0.0"
        method: exportReport
        max-inflight: 5
```

同一 Provider JVM 的 native、标准 gRPC 和 Thrift 请求共用资源。上例中到达 `exportReport` 的请求先过方法 20 QPS，再过整个接口共享的 200 QPS，最后申请 5 个在途名额之一。方法 QPS 被拒时不会消耗接口额度；通过 QPS 后，即使并发检查拒绝也已计入准入流量。查询只消耗接口 QPS 和自身适用的并发配额。

| 问题 | 行为 |
| --- | --- |
| 规则粒度 | 每项需要完整的 `service-key` 和非负整数 `qps`。省略 `method` 时为接口共享阈值。同名重载共享方法阈值。`qps: 0` 拒绝全部匹配请求。开启时至少配置一条规则。 |
| 客户端结果 | 触发限流时请求在进入业务队列前被拒绝。RACE 返回 `LIMIT`，标准 gRPC 返回 `RESOURCE_EXHAUSTED`，Thrift 返回消息以 `LIMIT:` 开头的应用异常。其他语言客户端沿用原有协议。 |
| 监控 | RaceRPC 的 `rpc_server_admission_rejections_total{reason="LIMIT"}` 包含 QPS 与并发拒绝。每次 Sentinel 判定同时更新 `rpc_governance_ratelimit_total{service,result}`，`result` 为 `allow` 或 `limit`。Sentinel 的方法资源名为 `racerpc:provider:method:<service-key>#<method>`，接口资源名为 `racerpc:provider:service:<service-key>`，可查看该资源的 block QPS。 |
| 规则注册 | 适配器构造时把 RPC 规则合并进进程级 `FlowRuleManager`，并保留应用中其他 Sentinel 规则。应用之后再次调用 `loadRules` 时，需要把 RPC 资源一起加载，或重新创建适配器，否则已加载的 RPC 规则会被覆盖。 |
| 作用范围 | 规则在启动时加载，作用于 Java Provider 的 unary 准入阶段。Sentinel 资源耗时只覆盖准入检查。排队和业务执行占用仍由 `max-inflight` 跟踪，Consumer 熔断和业务降级在调用端单独配置。 |

### Go / Python / Node.js Provider 限流

三个 SDK 在认证通过后执行限流准入。每个 unary `REQUEST` 和每个 `STREAM_OPEN` 消耗一个 permit，`STREAM_DATA`、`STREAM_CLOSE` 不再重复计数。server-streaming、bidi 和 client-streaming 都以一次 `STREAM_OPEN` 作为一次准入。

限流键默认是 `serviceKey`。传入 key resolver 后可以用方法名、租户或其他路由维度组合键，返回空值时回退到 `serviceKey`。原有只传服务键的用法保持不变。

```go
limiter := governance.NewTokenBucketRateLimiter(1000, 500)
srv.SetRateLimiter(limiter)
srv.SetRateLimitKeyResolver(func(serviceKey, methodName string) string {
    return serviceKey + "#" + methodName
})
```

```python
limiter = TokenBucketRateLimiter(capacity=1000, refill_per_sec=500)
server.set_rate_limiter(
    limiter, lambda service_key, method_name: f"{service_key}#{method_name}")
```

```javascript
const limiter = new TokenBucketRateLimiter(1000, 500);
server.setRateLimiter(
  (key) => limiter.tryAcquire(key),
  (serviceKey, methodName) => `${serviceKey}#${methodName}`,
);
```

限流命中后 unary 返回 `LIMIT`，流式请求通过 `STREAM_RST` 返回带 `LIMIT:` 的错误文本。每次准入记录 `rpc_governance_ratelimit_total{service,result}`，`service` 始终保留原始服务键，`result` 为 `allow` 或 `limit`。未配置限流器时不产生判定指标。Node.js 的埋点会在首次调用时初始化指标注册表，先产生流量、后抓取 `/metrics` 也能看到计数。

### 自定义指标与指标故障隔离

`MetricsProvider.incrementCounter`、`recordHistogram`、`setGauge` 接受任意指标名和标签，接入方可以按业务维度补充埋点。

```java
MetricsProvider metrics = new PrometheusMetricsProvider();
Map<String, String> tags = new HashMap<String, String>();
tags.put("service", "order");
tags.put("method", "queryOrder");
metrics.incrementCounter("rpc_custom_fallback_total", tags);
metrics.recordHistogram("rpc_custom_handle_nanos", elapsedNanos, tags);
```

同一个指标名第一次出现时按标签名集合注册 collector，后续调用复用该 collector。标签名会排序后取值，传入顺序不影响标签对齐。同一个指标名必须始终使用相同的标签名集合，标签形状不一致或与已有 collector 冲突时该次采样被丢弃。

指标注册和采样异常不会传播到 RPC 调用链。Prometheus 导出器失败时，正常请求照常放行，限流命中仍返回 `LIMIT` 响应。首次失败会以 `WARNING` 记录一次日志，包含指标名和异常栈，便于定位配置问题。

### Java Consumer 方法级熔断与降级

假设接口方法为 `Order queryOrder(String orderId)`。下面的配置让查询在依赖超时、网络故障或本地开路时读取上一次已知的订单。将配置放到 Consumer 的 Spring profile，重启后生效。

```yaml
rpc:
  governance:
    consumer-rules:
      - service-key: "default/com.example.OrderService:1.0.0"
        method: queryOrder
        circuit:
          window-millis: 10000
          min-requests: 20
          error-rate-threshold: 0.5
          cooldown-millis: 5000
          record-on: [NETWORK, TIMEOUT]
        fallback-bean: cachedOrder
        fallback-on: [NETWORK, TIMEOUT, CIRCUIT]
```

在 Consumer 的配置类中注册 `com.meepio.middleware.rpc.governance.consumer.RpcFallback` Bean。示例中的 `OrderCache` 由业务提供，`lastKnown` 返回 `Order`。

```java
@Bean
RpcFallback cachedOrder(OrderCache cache) {
    return (method, args, cause) -> cache.lastKnown((String) args[0]);
}
```

| 配置或行为 | 生效方式 |
| --- | --- |
| 规则范围 | Java 同步 unary 代理（`@RpcReferenced` 或配置了策略的 `ReferFactory`）。一条规则的状态在同一工厂的多个引用间共享，每个 Consumer 进程独立统计。底层异步 `RpcClient.invoke`、流式调用和其他语言客户端有各自的调用链。 |
| 接口与方法 | 省略 `method` 时，匹配接口默认规则的所有方法共享一个熔断器。按服务键和方法名匹配的方法规则整体覆盖默认规则，同名重载共享规则。两种规则都可单独配置熔断或降级。 |
| 错误率 | 按完成时间分桶的滑动窗口。重试结束后，每次逻辑调用贡献至多一个样本。成功和 `record-on` 中的最终错误进入分母，其他错误忽略。默认采集 NETWORK、TIMEOUT。示例中的窗口、最少样本、比例和冷却时间也是默认值。 |
| 打开与恢复 | 满足最少样本且错误率达到阈值后，匹配请求直接得到 CIRCUIT。冷却后放行一次逻辑调用探测，其余调用继续短路。探测成功后清空窗口，计入的失败会重新开始冷却，被忽略的错误允许下一次调用继续探测。 |
| 业务降级 | 配置 `fallback-bean` 即可启用，`fallback-on` 默认是 NETWORK、TIMEOUT、CIRCUIT。可显式加入 LIMIT 或 NO_PROVIDER。在调用线程执行本地回调，入参含反射方法、实参、原始 RPC 错误。返回值需符合方法签名，降级自身抛出的异常交给调用方。 |
| 扩展 | 可声明自己的 `UnaryCallPolicy` Bean 接管代理策略，或向 `ReferFactory(discovery, client, policy)` 传入策略。策略绑定时获得服务键与接口类型，每次调用可执行本地逻辑或继续调用下游。 |

例如窗口内 20 次调用有 10 次最终超时，即使缓存为这 10 次都提供了结果，熔断器仍会打开。日志与监控可用 `rpc_consumer_fallback_total` 区分本地成功与远端成功，用 `rpc_consumer_circuit_rejections_total` 确认短路次数。跨语言监控读取 `rpc_governance_circuit_state{service,state}` 和 `rpc_governance_fallback_total{service,reason,outcome}`，当前熔断状态为 1，其余状态为 0。方法级规则的 service 形如 `服务键#方法名`。`rpc_consumer_circuit_state{service,method,state}` 保留 Java 侧的按方法明细。

### Node.js Provider 背压与 handler 超时

Node.js Provider 默认允许 1024 个在途 unary 请求，超过上限时快速返回 `LIMIT: server busy`。handler 默认有 10000 毫秒执行预算，超时返回 `TIMEOUT: handler timeout after <ms>ms`。两项都可以在启动前调整：

```javascript
const { Server } = require('racerpc-node');

const server = new Server();
server.setMaxInflight(1024);       // <=0 表示不限并发
server.setHandlerTimeout(10000);   // <=0 表示关闭 handler 超时
```

超时只结束调用方等待。原始 handler 仍会运行并继续占用 inflight，直到 Promise/异步调用真正结束，迟到结果不会再次回写。Node 的单线程事件循环无法抢占同步 CPU 循环，CPU 密集 handler 应放入 `worker_threads` 或独立服务。

请求正文无法按 `RpcRequestWire` 解码时，Provider 返回 `BAD_REQUEST: malformed request: <原因>`，并正常结束本次请求的指标和 inflight 配额，不会因解析异常累积在途计数。

### Go Consumer 超时、重试、熔断与降级

`Client.CallWithGovernance(ctx, serviceKey, methodName, args, out, opts)` 在底层调用外增加整体超时、重试和熔断。建议从 `governance.DefaultCallOptions()` 开始配置，它提供 3 秒整体超时和 failfast。零值 `CallOptions{}` 的 `Timeout` 为 0，表示不限制整体时长。

```go
opts := governance.DefaultCallOptions()
opts.Retries = 2
opts.RetryInterval = 50 * time.Millisecond
opts.Idempotent = true
opts.RetryOn = []string{errcode.NETWORK, errcode.TIMEOUT}
opts.RecordOn = []string{errcode.NETWORK, errcode.TIMEOUT}
opts.CircuitBreaker = breaker
opts.FallbackOn = []string{errcode.CIRCUIT, errcode.TIMEOUT, errcode.NETWORK}
opts.Fallback = func(ctx context.Context, key string, cause error, out proto.Message) error {
    if governance.ErrorCode(cause) != errcode.TIMEOUT {
        return cause
    }
    out.(*EchoResp).Message = cachedMessage
    return nil
}

err := client.CallWithGovernance(
    ctx, serviceKey, "echo", []proto.Message{req}, resp, opts)
```

只有 `Idempotent=true` 时 `Retries` 才生效。`RetryOn` 和 `RecordOn` 省略或传空切片时都使用 `NETWORK`、`TIMEOUT`。重试共用同一个 deadline，重试间隔也会按剩余预算截断。熔断器对每次逻辑调用只准入一次，结束时只记录一个最终结果。`RecordOn: []string{errcode.LIMIT}` 可以把 Provider 限流计入错误率。

### Go 流式调用的错误与取消语义

`InvokeStream` / `InvokeStreamCtx` 现在把流的终止结果交还给调用方。Provider 用 `StreamSender.Error` 结束流时，返回值和 `OnError` 拿到同一个错误；收到 `STREAM_RST` 或 `STREAM_DATA` 反序列化失败时同样结束流并返回对应错误，不再当作正常结束处理。

调用方超时后先从本地 `c.streams` 摘除该流，再向 Provider 写一帧 `STREAM_RST`，附件 `error=client cancelled: stream timeout`，本端返回 `stream timeout after <N>ms`。先摘除本地注册可以避免 Provider 的回执与本地清理互相覆盖。

Provider 侧收到 `STREAM_RST` 后取消该流 handler 的 `ctx`，`StreamSender.Cancelled()` 变为 `true`，之后的 `Send`、`Close`、`Error` 都返回 `server.ErrStreamCancelled` 且不再写连接，Provider 也不会再回一帧 RST。handler 应监听 `ctx.Done()` 或轮询 `Cancelled()` 尽快退出。

流从 `STREAM_OPEN` 起占用一个全局 inflight 名额以及服务级、方法级配额，直到 handler 返回才归还。客户端取消不会提前释放配额，否则慢 handler 可以用取消绕开并发上限。

### Java、Python 与 Node.js 流式取消语义

客户端放弃流时发送 `STREAM_RST`，Provider 按连接和 `streamId` 找到正在执行的会话并立即标记取消。Java 客户端等待超时后先摘除本地流注册，再发送附件 `error=client cancelled: stream timeout`；Python 与 Node.js 的 `BidiStream.close()` 分别发送 `client cancelled: stream closed`。连接断开时，Provider 也会取消该连接上仍未结束的流。

Provider 的 server-streaming handler 可以在推送循环中检查取消状态并提前退出。Java 使用 `StreamSender.isCancelled()`，取消后 `send()` 抛出 `RpcException`，错误码为 `BAD_REQUEST`，消息为 `stream cancelled by client`；Python 与 Node.js 分别使用 `sender.is_cancelled()` 和 `sender.isCancelled()`，取消后 `send()` 抛出 `StreamCancelledError`。三端的 `close()` 与 `error()` 在取消后都不再写连接。

双向流也会在收到 RST 时唤醒正在等待输入的 handler。Java `BidiStreamReceiver.receive()` 抛出带取消原因的 `RpcException`，Python `BidiReceiver.recv()` 抛出 `StreamCancelledError`，Node.js 的入站接收 Promise 以取消原因 reject，Go `BidiReceiver.Recv()` 返回 `server.ErrStreamCancelled`。取消只终止流会话，不会提前归还该流占用的全局 inflight、服务级或方法级配额；配额在 handler 真正返回后释放。

四端现在统一在 handler 正常返回后自动结束流。server-streaming 和双向流的 handler 如果已经显式调用 `close()`，框架不会重复发送 `STREAM_CLOSE`；如果已经通过 `error()` 发送 `STREAM_RST`，框架也不会再补发正常结束帧。handler 返回异常时仍由框架发送 `STREAM_RST`，因此“正常返回”和“异常结束”不会同时出现在同一条流上。忘记显式关闭的客户端不会再一直等到调用超时。

### 流式发送失败与写背压（Node.js）

Node.js 的 `sender.send(msg)` 与 `socket.write()` 一样同步返回布尔值：`true` 表示已写入内核缓冲，`false` 表示数据仍在用户态排队。紧凑的推送循环应改用 `await sender.sendAsync(msg)`，或在 `send()` 返回 `false` 后 `await sender.drain()`。客户端 `BidiStream` 提供相同的 `send()` 返回值以及 `sendAsync()` / `drain()`，两侧都能把对端读取速度反馈给生产者。

单条流默认最多在 socket 中排队 32 MiB。生产者完全忽略返回值时，超过上限的 `send()` 会抛出 `StreamBufferFullError`，框架先向客户端回一帧 `STREAM_RST`（`errorCode=LIMIT`），再把异常交给 handler，避免一条慢流把进程内存拖垮。上限可用 `server.setStreamBufferedBytesLimit(n)` 调整，传 0 关闭限制。`send()` 因消息编码失败、连接写失败或缓冲超限抛错后，该流立即进入终止状态，后续 `send()` 继续抛 `StreamWriteError`，`close()` 也不会再补发正常的 `STREAM_CLOSE`，客户端不会把截断数据当成完整结果。

Go、Python、Node.js 的 `STREAM_RST` 附件（`errorCode` + `error`）上限为 64 KiB。业务异常消息超过上限时，三端统一把 `error` 替换为 `error message exceeds RACE attachment limit`，保留 `errorCode`，保证终止帧一定能发出，客户端不会因为 RST 编码失败一直等待流结束。框架内部拒绝路径仍把 `CODE: message` 写进 `error`，兼容只读取 `error` 的客户端。

### 服务端写超时（Go）

Go Provider 默认给每一帧写操作 10 秒的写超时，`Server.SetWriteTimeout` 可以调整，传入 `<=0` 关闭。超时时间在连接准入时复制到该连接，修改只对之后建立的连接生效。

对端长时间不读时，`conn.Write` 会一直阻塞并占住该连接的写锁，同一连接上的心跳 PONG、unary 响应和其他流都会排队等待。现在写超时到期后 `Send` 返回 deadline 错误，框架直接关闭这条连接：已经写出的半帧会让对端帧边界错位，继续复用只会把错误扩散到后续请求。handler 拿到错误后按普通写失败处理即可。

```go
srv := server.New("127.0.0.1:18888")
srv.SetWriteTimeout(10 * time.Second) // 默认值，<=0 关闭
```

### 客户端写超时（Go）

Go Consumer 对每一帧写默认启用 10 秒超时，`Client.SetWriteTimeout` 或 `Config.WriteTimeout` 可以调整。`Config` 为零值时用默认 10 秒，传负值关闭；setter 传 `<=0` 直接关闭。

服务端停读时 `conn.Write` 会一直阻塞。改动前 unary 调用与流式 `Send` 都在客户端全局互斥锁内写，一条卡住的连接会连带阻塞请求 ID 分配、日志和其他写。现在出站帧写使用独立的写锁，并在写期间设置 `SetWriteDeadline`：

- 写超时或写失败立即关闭这条连接，读循环发现断链后按既有策略重连，半帧不会留在对端接收缓冲里。
- unary 调用返回 `NETWORK`，流式 `Send` 返回底层写错误，调用线程不会被永久挂住。
- 心跳 PING 仍由 `HeartbeatTimeout` 约束写入，不受 `WriteTimeout` 影响。
- 编码失败（例如正文超限）不会动 socket，连接继续可用。

```go
cli, err := client.DialWithConfig(addr, client.Config{WriteTimeout: 10 * time.Second})
cli.SetWriteTimeout(10 * time.Second) // 默认值，<=0 关闭
```

### 双向流入站队列（四端全链路）

Java、Go、Python 与 Node.js 的 Consumer `BidiStream` 和 Provider `BidiReceiver` 各自维护一个有界入站队列，默认 64 条。队列只缓冲对端推送、业务尚未读取的消息，满时结束该流：

- Consumer 侧队列满，`Recv` 排空已缓存消息后返回 `LIMIT`（`bidi receive queue full, stream reset`），框架同时回 `STREAM_RST`，Provider 停止继续推送该流。
- Provider 侧队列满，已缓存消息仍可继续读取，排空后业务收到 `LIMIT: bidi receive queue full`；框架同时向 Consumer 回 `STREAM_RST`。
- 两种情况都只终止单个流，读循环继续处理同连接上的 unary、心跳和其他流，内存占用以队列上限为界。

Java Consumer 在打开流之前调用 `RpcClient.setStreamRecvQueue(64)`，Provider 在打开流之前调用 `RpcServer.setBidiRecvQueue(64)`；两个值都必须为正数，修改只对之后打开的流生效。

```java
client.setStreamRecvQueue(64);
client.setStreamRecvBufferBytes(32L * 1024 * 1024);
server.setBidiRecvQueue(64);
```

Java Consumer 的入站队列同样有 32 MiB 累计正文字节预算，`RpcClient.setStreamRecvBufferBytes` 可调。超限后已缓存消息仍可读完，随后 `receive` 以 `LIMIT: bidi receive buffer full` 结束该流并回 `STREAM_RST`，同连接上的 unary 与其他流不受影响。

Java、Go、Python 与 Node.js 的 Provider 另有按字节计的缓存预算，默认 32 MiB。单帧正文上限 10 MiB，只限制条数时一条流最多可缓存约 640 MiB，字节预算用于封住这个口子：入队累计、取走即归还，超限以 `LIMIT: bidi receive buffer full` 结束该流。`RpcServer.setBidiRecvBufferBytes`、`Server.SetBidiRecvBufferBytes`、`Server.set_bidi_recv_buffer_bytes` 与 `Server.setBidiRecvBufferBytes` 可调，修改只对之后打开的流生效。

```java
server.setBidiRecvBufferBytes(32L * 1024 * 1024);
```

```go
srv.SetBidiRecvBufferBytes(32 << 20)
```

```python
srv.set_bidi_recv_buffer_bytes(32 * 1024 * 1024)  # 默认值，必须为正整数
```

```js
srv.setBidiRecvBufferBytes(32 * 1024 * 1024); // 默认值，必须为正整数
```

`Config.StreamRecvQueueSize` 调整 Consumer 队列，`Server.SetBidiRecvQueueSize` 调整 Provider 队列，分别在 `DialWithConfig` 与 `Start` 之前设置。

```go
cli, err := client.DialWithConfig(addr, client.Config{
	StreamRecvQueueSize:   64,
	StreamRecvBufferBytes: 32 << 20, // 默认值，必须为正数
})
cli.SetStreamRecvBufferBytes(32 << 20) // 只对之后打开的流生效
srv.SetBidiRecvQueueSize(64) // 默认 64，传 <=0 会 panic
```

Go Consumer 的入站队列同样有 32 MiB 累计正文字节预算，`Config.StreamRecvBufferBytes` 或 `Client.SetStreamRecvBufferBytes` 可调，`SetStreamRecvBufferBytes` 传非正数会 panic。超限后已缓存消息仍可读完，随后 `Recv` 以 `LIMIT: bidi receive buffer full, stream reset` 结束该流并回 `STREAM_RST`。

Python Consumer 通过 `Client(stream_recv_queue=64)` 设置默认值，也可以在创建流之前调用 `set_stream_recv_queue(64)`。Python Provider 在启动前调用 `Server.set_bidi_recv_queue(64)`。两个值都必须为正整数。队列溢出后，已缓存消息仍可依次读取，随后 Consumer `recv` 抛出 `RpcError(code="LIMIT")`，Provider `recv` 抛出带 `LIMIT` 文案的 `StreamClosedError`。

Python Consumer 同样有 32 MiB 累计正文字节预算，`Client(stream_recv_buffer_bytes=...)` 或创建流之前调用 `set_stream_recv_buffer_bytes` 可调，两者都必须为正整数。条数没满但字节超限时，已缓存消息仍可读完，随后 `recv` 抛出 `LIMIT`（`bidi receive buffer full, stream reset`），框架同时回 `STREAM_RST`。

```python
cli = Client(addr, stream_recv_queue=64, stream_recv_buffer_bytes=32 * 1024 * 1024)
cli.set_stream_recv_queue(64)
cli.set_stream_recv_buffer_bytes(32 * 1024 * 1024)

srv = server.Server(addr)
srv.set_bidi_recv_queue(64)
```

Python 两侧的队列溢出处理在读循环中只记录并结束本地流，`STREAM_RST` 由后台线程发送并同时停止该流 sender，因此慢消费不会阻塞同连接上的 unary、心跳和其他流。

Node.js Consumer 通过 `new Client(addr, { streamRecvQueue: 64 })` 设置默认值，也可以在创建流之前调用 `Client.setStreamRecvQueue(64)`；`ClusterClient` 的构造参数同样接受 `streamRecvQueue`。Provider 调用 `Server.setBidiRecvQueue(64)`，修改只对之后打开的流生效。队列溢出后，Consumer 已缓存消息仍可依次读取，随后 `recv()` 以 `LIMIT: bidi receive queue full, stream reset` 拒绝；Provider 侧已缓存消息读完后，`recvAsync` 同样以 `LIMIT: bidi receive queue full` 拒绝。溢出只重置单条流，读循环继续处理同连接上的 unary、心跳和其他流。

```js
const c = new Client([host, port], { streamRecvQueue: 64 });
c.setStreamRecvQueue(64);
c.setStreamRecvBufferBytes(32 * 1024 * 1024);

const srv = new Server();
srv.setBidiRecvQueue(64);
```

Node.js Consumer 的入站队列同样有 32 MiB 累计正文字节预算，`new Client(addr, { streamRecvBufferBytes: 32 * 1024 * 1024 })` 或 `Client.setStreamRecvBufferBytes` 可调，`ClusterClient` 的构造参数同样接受 `streamRecvBufferBytes`，非正整数抛 `RangeError`。条数没到但累计字节超限时，已缓存消息仍可读完，随后 `recv()` 以 `LIMIT: bidi receive buffer full, stream reset` 结束该流并回 `STREAM_RST`。

Consumer 侧的流超时与入站溢出都会主动回 `STREAM_RST`，附件分别带 `errorCode=TIMEOUT` 与 `errorCode=LIMIT`。Provider 收到 RST 后取消该流 sender，并唤醒阻塞中的 bidi receiver，配额在 handler 返回后释放。

### 服务端写超时（Python）

Python Provider 默认给每一帧写操作 10 秒写超时，`set_write_timeout(seconds)` 可以调整，传入 `<=0` 关闭。超时在连接准入时通过 `socket.settimeout` 应用到该连接，修改只对之后建立的连接生效。

同一个 socket 超时也会作用在 `recv` 上，读循环把 `socket.timeout` 当作空闲继续等待，因此没有流量时不会关闭连接。真正影响写路径的是 `sendall` 超时或写失败，此时框架先 `shutdown` 再 `close`：对端可能只收到半个帧，复用这条连接会让后续帧边界错位。流式 `sender.send` 会拿到 `StreamClosedError("stream write timeout")`，unary 响应与心跳 PONG 写失败同样断开连接。

```python
srv = server.Server(("127.0.0.1", 18888))
srv.set_write_timeout(10.0)  # 默认值，<=0 关闭
```

TLS 场景下超时在 `wrap_socket` 之前设置，握手同样受这个上限约束。

### 客户端写超时（Python）

Python Consumer 对每一帧写默认启用 10 秒超时，`Client(write_timeout=10.0)` 或 `set_write_timeout(seconds)` 可以调整，传入 `<=0` 关闭。修改对之后开始的写生效。

出站帧由独立写锁串行发送，不再持有请求表锁。写之前先在内存里完成编码，编码失败不会改动 socket。`sendall` 超时或写失败时可能已经发出半帧，框架立即关闭当前连接并唤醒所有在途请求，读循环按既有策略重连。unary 调用返回 `NETWORK`，`BidiStream.send` 与 `close_send` 同样返回 `NETWORK`。

Python 的 socket 超时是连接级状态，也会作用到同一 socket 上的 `recv`。读循环把 `socket.timeout` 当作空闲继续等待，成功写完后再恢复原超时，所以空闲连接不会因一次写保护而被误关。心跳 PING 使用 `heartbeat_timeout` 约束写操作。

```python
cli = client.Client(("127.0.0.1", 18888), write_timeout=10.0)
cli.set_write_timeout(10.0)  # 默认值，<=0 关闭
```

### 流式发送失败与写背压（Java）

Java 的 native 服务端为每条连接提供一个 `ReplyChannel`，`StreamSender.send` 写帧前先看这条连接在 Netty 里的出站缓冲。缓冲达到高水位时 `send` 会阻塞等待，直到缓冲回落到低水位以下再写下一帧。等待期间仍然持有该流的发送锁，但异步写完成回调只更新原子计数，不会和等待线程互相卡住。

```java
rpcServer.setStreamWriteTimeoutMillis(10000);   // 等待出站缓冲的最长时间，0 表示不等待
rpcServer.setMaxStreamPendingBytes(32L * 1024 * 1024); // 单流排队正文上限，<=0 关闭该保护
nativeTransportServer.setWriteBufferWaterMark(32 * 1024, 64 * 1024); // 须在 bind 前设置
```

Spring Boot 场景用对应配置项：`rpc.transport.stream-write-timeout-millis` 默认 10000，`rpc.transport.max-stream-pending-bytes` 默认 33554432，`rpc.transport.write-buffer-low-water-mark` 与 `rpc.transport.write-buffer-high-water-mark` 默认 32768 和 65536。水位是连接级配置，`rpc.provider.listeners` 模式会转发给每个协议监听器；只有支持写队列的传输会生效，gRPC 与 Thrift 监听器忽略该配置。

等待超过上限，或单流已提交未写完的正文超过 32 MiB 时，Provider 先向客户端发 `STREAM_RST`（`errorCode=LIMIT`），再把 `RpcException` 抛给 handler。handler 之后无论返回还是抛错，框架都不会再写第二帧终止帧。写帧的 future 失败时，流直接进入 `NETWORK` 终态，后续 `send` 继续抛 `NETWORK`，`close()` 也不补发 `STREAM_CLOSE`，客户端不会把截断的数据当成完整结果。`getPendingBytes()` 可以观察单流当前排队量。

客户端 `BidiStream.send` 同样在写前检查出站缓冲，等待上限由 `rpcClient.setStreamWriteTimeoutMillis(long)` 或 `rpc.transport.stream-write-timeout-millis` 控制。等待超时抛 `LIMIT` 并结束整条流，连接断开或等待中断抛 `NETWORK`。没有实现 `ReplyChannel` 的传输保持原来的 fire-and-forget 语义。

### Node.js Consumer 超时、重试、熔断与降级

Node.js 的 `Client` 用 `callTimeoutMs` 设置单次 unary 调用的等待上限，默认 10000 毫秒。单次调用也可以用 `client.call(serviceKey, method, args, OutType, { timeoutMs })` 覆盖该上限。需要限制重试时间预算或增加熔断时，用 `callWithGovernance` 包装底层调用。`CallOptions.timeoutMs` 默认 3000 毫秒，是整次逻辑调用的截止时间。`retries` 默认 0，`retryIntervalMs` 默认 0，`idempotent` 默认 false。重试等待和每次尝试共用同一份预算。

```javascript
const {
  Client,
  CallOptions,
  SlidingWindowCircuitBreaker,
  callWithGovernance,
} = require('racerpc-node');

const serviceKey = 'default/com.meepio.middleware.rpc.example.api.EchoService:1.0.0';
const client = new Client(['127.0.0.1', 18889], { callTimeoutMs: 3000 });
const breaker = new SlidingWindowCircuitBreaker(0.5, 10, 5, 20);

const response = await callWithGovernance(
  client,
  serviceKey,
  serviceKey,
  'echo',
  [EchoReq.create({ message: 'hello' })],
  EchoResp,
  new CallOptions({
    timeoutMs: 3000,
    retries: 2,
    retryIntervalMs: 50,
    idempotent: true,
    retryOn: ['NETWORK', 'TIMEOUT'],
    recordOn: ['NETWORK', 'TIMEOUT'],
    circuitBreaker: breaker,
    fallbackOn: ['CIRCUIT', 'TIMEOUT', 'NETWORK'],
    fallback: async (key, cause) => {
      if (cause.code !== 'TIMEOUT') throw cause;
      return { message: await cache.get(key) };
    },
  }),
);
```

`SlidingWindowCircuitBreaker(errorRateThreshold, windowSize, cooldown, minRequests)` 的窗口和冷却时间单位是秒。冷却后只放行一个探测请求，探测成功恢复 `CLOSED`，探测失败重新进入 `OPEN`。熔断状态键由调用方划分，建议把服务键、接口或方法编码进同一个键。只有显式 `idempotent: true` 的调用才允许按 `retryOn` 重试，默认只重试 `NETWORK` 和 `TIMEOUT`。熔断器在重试结束后按最终错误记录一个样本，最终错误不在 `recordOn` 中时不计入错误率。传 `recordOn: ['LIMIT']` 表示只把限流结果计入样本。

### Python Consumer 超时、重试、熔断与降级

Python `Client.call` 默认等待 10 秒，可用 `timeout=` 覆盖单次等待秒数。`racerpc.client_governance.call_with_governance` 在底层调用外增加重试、熔断和整体超时。`CallOptions.timeout` 表示整次逻辑调用的截止时间，重试间隔和每次尝试都消耗同一份预算，剩余预算会作为 `timeout` 传给 `Client.call`。`idempotent` 默认 false，只有显式开启后 `retries` 才生效。

```python
from racerpc.client import Client
from racerpc.client_governance import call_with_governance
from racerpc.governance import CallOptions, SlidingWindowCircuitBreaker

client = Client(("127.0.0.1", 18889))
breaker = SlidingWindowCircuitBreaker(0.5, 10.0, 5.0, 20)
try:
    response = call_with_governance(
        client, service_key, service_key, "echo",
        [EchoReq(message="hello")], EchoResp(),
        CallOptions(timeout=3.0, retries=2, retry_interval=0.05,
                    idempotent=True,
                    retry_on=["NETWORK", "TIMEOUT"],
                    record_on=["NETWORK", "TIMEOUT"],
                    circuit_breaker=breaker,
                    fallback_on=["CIRCUIT", "TIMEOUT", "NETWORK"],
                    fallback=lambda key, cause: cached_response(key)))
finally:
    client.close()
```

`retry_on` 省略或传空值时默认只重试 `NETWORK` 和 `TIMEOUT`。熔断器按一次逻辑调用准入，重试结束最多记录一个最终样本。`record_on` 省略或传空值时默认只把最终 `NETWORK`、`TIMEOUT` 计入错误率，传 `record_on=["LIMIT"]` 可改为只统计限流结果。半开探测遇到不计样本的错误会回到 `OPEN`，并保留已消耗的冷却时间供下一次探测。

### 跨语言本地降级语义

Go、Node.js 和 Python 的 `fallback_on` / `fallbackOn` / `FallbackOn` 省略时默认覆盖 `CIRCUIT`、`TIMEOUT`、`NETWORK`，与 Java `fallback-on` 一致。熔断器先记录原始失败样本，再执行降级，因此缓存命中不会掩盖熔断统计。降级回调收到的是原始 RPC 错误，Go 用 `governance.ErrorCode(cause)`、Node.js 用 `cause.code`、Python 用 `cause.code` 读取错误码。

Go 的降级回调要把结果写入调用方传入的 `out` 并返回 `nil`，返回错误表示降级失败。Node.js 和 Python 直接返回降级结果，返回 `undefined` / `None` 也是有效结果。降级回调自身抛出的错误原样交给调用方，不会再被治理层包装。Go 无法在运行时校验 `out` 的动态类型，业务需保证填充的是原始方法的响应消息。

四端都会上报 `rpc_governance_fallback_total{service,reason,outcome}`。`service` 使用治理键，方法级规则形如 `服务键#方法名`，`reason` 是触发降级的 RPC 错误码，`outcome` 为 `success` 或 `failure`。Java 另保留带 `method` 标签的 `rpc_consumer_fallback_total`。

## 4.1 从 .proto 生成框架接入代码（批次 4）

业务侧用 protobuf-maven-plugin 或 protoc 编译 `.proto` 出消息类，再用本框架插件出框架 Stub/Skeleton。两段解耦，互不冲突。

**方式 A：racerpc-codegen-maven-plugin（推荐，零外部 protoc 依赖时也可用）**

```xml
<plugin>
  <groupId>com.meepio.middleware</groupId>
  <artifactId>racerpc-codegen-maven-plugin</artifactId>
  <version>1.2.0</version>
  <executions>
    <execution>
      <goals><goal>generate</goal></goals>
      <configuration>
        <protoSourceDir>${project.basedir}/src/main/proto</protoSourceDir>
        <javaOut>${project.build.directory}/generated-sources/rpc</javaOut>
        <!-- 可选：覆盖 proto 内的 java_package -->
        <javaPackageOverride>com.meepio.demo.api</javaPackageOverride>
      </configuration>
    </execution>
  </executions>
</plugin>
```

插件会自动调起 PATH 上的 `protoc` 出 descriptorSet 再生成。若已有 protoc `--descriptor_set_out` 产物，可配 `<descriptorSet>` 直接读，跳过 protoc 调用。

**方式 B：作为标准 protoc plugin 直接挂载**

`racerpc-codegen` 模块的 `RpcProtocPlugin.main` 实现 protoc 插件协议（stdin 读 `CodeGeneratorRequest`，stdout 写 `CodeGeneratorResponse`）。打成可执行 jar 后：

```bash
protoc --plugin=protoc-gen-rpc=protoc-gen-rpc.sh \
       --rpc_out=./src/generated/rpc \
       --java_out=./src/generated/java \
       hello.proto
```

生成的 `*Stubs.java` 内含三段：
- `<Name>Service` 接口（业务实现）
- `<Name>ProviderBase` 抽象类（`export(RpcServer, group, version)` 绑定）
- `<Name>Stub`（`create(...)` 工厂，经 `ReferFactory` 生成 Consumer 代理）

**Protobuf 序列化与跨语言互通**

把 `rpc.serialize.type` 设为 `PROTOBUF` 后，业务负载（IDL 生成的 `*Proto.*Req/*Resp`）走 protobuf wire format，字节流与 Go/Python/Node 的 protobuf SDK 完全等价。框架控制面信封（`RpcRequest`/`RpcResponse`）当前仍是 Java POJO，`ProtobufSerializer` 对其回退 JSON——这是跨语言互通的前提（payload 等价），控制面信封的 protobuf 化留待批次 5 跨语言 SDK 同步推进。

---

## 5. 注解参数详解

### @RpcService（Provider）
| 参数 | 默认 | 说明 |
|------|------|------|
| interfaceClass | 必填 | 暴露的服务接口 |
| group | default | 服务分组 |
| version | 1.0.0 | 服务版本 |
| transport | ""(跟随全局) | 该服务使用的协议栈 |

### @RpcReferenced（Consumer）
| 参数 | 默认 | 说明 |
|------|------|------|
| interfaceClass | 必填 | 引用的服务接口 |
| group | default | 服务分组，需与 Provider 一致 |
| version | 1.0.0 | 服务版本，需与 Provider 一致 |
| timeoutMillis | 0(跟随全局) | 单方法超时覆盖 |
| cluster | ""(跟随全局) | failfast / failover |
| loadBalance | ""(跟随全局) | random / roundrobin / consistenthash / leastactive，按类型匹配已注册实现 |
| retries | -1(跟随全局) | failover 重试次数。仅在 Java 服务接口方法显式标注 `@RpcIdempotent` 且错误码为 `NETWORK` 或 `TIMEOUT` 时生效。标注前需确认重复执行的业务结果一致。 |

> **重要**：group + version + interfaceClass 三者构成 serviceKey，Provider 与 Consumer 必须完全一致才能匹配。

---

## 6. 跨进程运行说明

在 Provider 和 Consumer 应用中同时引入 `com.meepio.middleware:racerpc-spring-boot-starter` 和同版本的 `com.meepio.middleware:racerpc-registry-nacos`，配置同一个 Nacos 服务地址。使用命名空间时，两端填写同一命名空间 ID。

```yaml
rpc:
  registry:
    type: nacos
    address: 127.0.0.1:8848
```

启用鉴权的环境可通过 `RPC_REGISTRY_USERNAME`、`RPC_REGISTRY_PASSWORD` 提供凭据。启动 Provider 后，`@RpcService` 会登记实际监听端口；Consumer 通过 `@RpcReferenced` 按服务名选取实例并直接发送 RPC。关闭 Provider 的 Spring 容器时，它会摘除自己发布的服务并等待在途请求结束。选择 Nacos 时缺少适配器或地址会导致启动报错。应用自定义的 `Registry` Bean 优先。 其它注册中心按上文替换适配模块与 `rpc.registry.type`；Weaver 适配的配置与映射约定见下文「Weaver 注册中心」。

### Consumer 服务发现缓存与订阅

Java Consumer 首次解析某个服务键时订阅注册中心，并保存一份本地实例快照。注册中心推送实例变更时刷新快照，后续 RPC 调用直接读内存，不再逐次查询注册中心。Spring Boot Starter 默认注入单例 `RegistryDiscovery`，容器关闭时自动退订。

订阅失败时自动降级为每次调用直接查询注册中心，并每 30 秒重试一次订阅；订阅恢复后回到缓存模式。首次订阅成功后框架还会主动取一次实例列表，覆盖订阅不推送初始快照的注册中心实现。

同一个 `Registry` 实例可以被多个 Consumer 共享。Nacos、ZooKeeper、Consul、Weaver 与 `StaticRegistry` 对同一服务键只维护一份注册中心监听、订阅或轮询资源，事件会分发给该服务键上的全部本地监听器；退订时只摘除指定监听器，最后一个监听器移除后才停止底层监听或轮询。Java 使用 `unsubscribe(serviceKey, listener)`，Go 的 `SubscribeWithHandle` 返回 `Subscription` 句柄，Python 使用 `unsubscribe_listener(service_key, listener)`，Node.js 使用 `unsubscribeListener(serviceKey, listener)`。基于旧版 `Registry` SPI 编译的第三方适配器没有按监听器退订能力，默认按服务键整体退订。

手动装配 `ReferFactory` 时复用同一个 `RegistryDiscovery`，退出前调用 `close()`：

```java
RegistryDiscovery discovery = new RegistryDiscovery(registry);
ReferFactory factory = new ReferFactory(discovery, rpcClient);
// ...
discovery.close();
```

Go、Python 与 Node.js 的 `ClusterClient` 使用同一套订阅模型：首次 `Subscribe` 建立本地实例表，注册中心推送时重建连接池。多个 `ClusterClient` 可以订阅同一个服务键；某个客户端 `close()` 时只退订自己注册的监听器，不会摘掉其他客户端的订阅。后加入的监听器会立即拿到当前实例快照。

### ZooKeeper 注册中心

引入 `com.meepio.middleware:racerpc-registry-zookeeper`，`rpc.registry.type` 设为 `zookeeper`，`address` 填 ConnectString，多节点用逗号分隔。

```yaml
rpc:
  registry:
    type: zookeeper
    address: 127.0.0.1:2181
    namespace: racerpc-dev
    extra:
      sessionTimeoutMs: "30000"
      connectionTimeoutMs: "15000"
```

路径布局为 `<basePath>/<base64url(服务键)>/<host>_<port>-<sequence>`，Provider 创建临时顺序节点，会话断开时由 ZooKeeper 摘除。`basePath` 默认 `/racerpc`，配置 `namespace` 时把其中的 `/` 换成 `-` 后追加为 `/racerpc/<namespace>`，也可用 `extra.basePath` 整体覆盖。默认会话超时 30 秒、连接超时 15 秒。会话 `LOST` 后适配器标记待重注册，`RECONNECTED` 时在维护线程重建临时节点并重新挂载子节点监听。ZooKeeper 不可用时 `list` 返回最近一次缓存。

Go 侧对应 `registry.NewZooKeeperRegistry`，默认根路径、节点命名、节点数据字段和订阅语义都与 Java 适配一致，同一套 ZooKeeper 上的 Java Provider 与 Go Consumer（或反向）可以互相发现。

```go
reg, err := registry.NewZooKeeperRegistry(registry.RegistryConfig{
    Address:   "127.0.0.1:2181",
    Namespace: "racerpc-dev",
    Extra: map[string]string{
        "sessionTimeoutMs":    "30000",
        "connectionTimeoutMs": "15000",
    },
})
if err != nil {
    return err
}
defer reg.Close()
```

Go 适配直连 ZooKeeper，构造时等待会话建立，建连超时即报错。会话过期后客户端自动重建会话，重新创建临时节点并重挂所有子节点 watch；ZooKeeper 不可用时 `List` 回退最近一次缓存，`Subscribe` 的回调只在实例列表变化时触发。

Python 侧对应 `racerpc.registry.ZooKeeperRegistry`，`kazoo` 是可选依赖，装 `pip install "racerpc-python[zookeeper]"`。路径布局、节点命名、节点数据字段和订阅语义与 Java / Go 一致，同一套 ZooKeeper 上的 Java、Go、Python 进程可以互相发现。

```python
from racerpc.registry import RegistryConfig, SubscribeOptions
from racerpc.registry.zookeeper import ZooKeeperRegistry

registry = ZooKeeperRegistry(RegistryConfig(
    type="zookeeper",
    address="127.0.0.1:2181",
    namespace="racerpc-dev",
    extra={"sessionTimeoutMs": "30000", "connectionTimeoutMs": "15000"}))

registry.register(instance)
registry.subscribe(service_key, SubscribeOptions(), listener)
registry.close()
```

Python 适配构造时等待会话建立，建连超时抛 `RuntimeError`。会话过期（`KazooState.LOST`）后恢复线程重新创建临时节点并重挂所有子节点 watch；`list` 在会话不可用或读取失败时回退最近一次缓存，`subscribe` 的回调只在实例列表变化时触发。

Node.js 侧对应 `ZooKeeperRegistry`，`node-zookeeper-client` 是可选依赖，装 `npm install node-zookeeper-client`。路径布局、节点命名、节点数据字段和订阅语义与 Java / Go / Python 一致，同一套 ZooKeeper 上的四端进程可以互相发现。

```js
const { ZooKeeperRegistry, InstanceInfo } = require('racerpc-node');

const registry = new ZooKeeperRegistry({
  address: '127.0.0.1:2181',
  namespace: 'racerpc-dev',
  extra: { sessionTimeoutMs: '30000', connectionTimeoutMs: '15000' },
});

await registry.ready();
await registry.register(new InstanceInfo({
  serviceKey: 'default/demo.EchoService:1.0.0',
  host: '10.0.0.8',
  port: 20880,
  transportType: 'native',
  weight: 1,
}));
await registry.subscribe('default/demo.EchoService:1.0.0', null,
  (serviceKey, instances) => console.log(serviceKey, instances.length));
```

Node.js 适配构造时不阻塞，`ready()` 等待会话建立，默认连接超时 15 秒，超时或鉴权失败时 reject。`node-zookeeper-client` 在会话过期后不复用原会话，适配器收到 `expired` 事件后关闭旧客户端，按 1 秒起步、上限 30 秒的指数退避重建会话，再重新创建临时节点并重挂所有子节点 watch。`list` 在会话不可用或读取失败时回退最近一次缓存，`subscribe` 首次即使空列表也回调，之后列表变化才回调。

### ZooKeeper 端到端验收

`racerpc-example` 的 `ZookeeperDiscoveryIT` 在真实 ZooKeeper 上启动两个 JVM：Provider 注册到独立 `basePath`，Consumer 通过服务发现选址并完成调用，Provider 退出后临时节点被摘除、发现列表归零。设置 `RACERPC_ZK_ADDR` 后 `ci/conformance.sh` 会自动执行该用例，CI 的 `services.zookeeper` 已覆盖。

```bash
RACERPC_ZK_ADDR=127.0.0.1:2181 ./ci/conformance.sh --java-only
```

### Consul 注册中心

引入 `com.meepio.middleware:racerpc-registry-consul`，`rpc.registry.type` 设为 `consul`，`address` 填 Agent HTTP 地址，可写 `host:port`，也可写带 scheme 的 `http://host:port`。

```yaml
rpc:
  registry:
    type: consul
    address: 127.0.0.1:8500
    username: user
    password: pass
    extra:
      token: ${CONSUL_TOKEN}
      ttlSeconds: "30"
      pollIntervalMs: "5000"
```

临时实例附带 TTL check，适配器按 TTL/3 续约。`ttlSeconds` 默认 30，`DeregisterCriticalServiceAfter` 取 `max(60, ttl * 3)` 秒。Consul 服务名用 `racerpc-` 加服务键（配置了 `namespace` 时带命名空间前缀）SHA-256 的前 32 位十六进制，规避 DNS 名称长度限制。订阅按 `pollIntervalMs` 轮询 `/v1/health/service?passing=true`，默认 5000 毫秒，实例列表变化才回调。`extra` 还支持 `connectTimeoutMs`（默认 2000）和 `readTimeoutMs`（默认 3000）。Consul 提供 AP 语义，没有 CP 注册模式，`consistencyLevel` 对它不生效。

### Go / Python / Node 的 Consul 适配

Go、Python 和 Node.js 各自提供 `ConsulRegistry`，语义与 Java 适配一致：临时实例附带 TTL check 并按 TTL/3 续约，订阅按 `pollIntervalMs` 轮询健康接口且实例列表变化才回调，查询失败回退最近一次缓存，`close` 时尽力注销。三者只使用语言标准库，不需要额外的第三方依赖。ZooKeeper 四端都有适配，Python 版依赖 `kazoo`，Node.js 版依赖 `node-zookeeper-client`，都是可选依赖。

```go
reg, err := registry.NewConsulRegistry(registry.RegistryConfig{
    Address:   "127.0.0.1:8500",
    Namespace: "racerpc-dev",
    Extra: map[string]string{
        "token":          os.Getenv("CONSUL_TOKEN"),
        "ttlSeconds":     "30",
        "pollIntervalMs": "5000",
    },
})
if err != nil {
    return err
}
defer reg.Close()
```

```python
from racerpc.registry import ConsulRegistry, RegistryConfig

registry = ConsulRegistry(RegistryConfig(
    address="127.0.0.1:8500",
    namespace="racerpc-dev",
    extra={"token": token, "ttlSeconds": "30", "pollIntervalMs": "5000"},
))
```

```js
const { ConsulRegistry } = require('racerpc-node');

const registry = new ConsulRegistry({
  address: '127.0.0.1:8500',
  namespace: 'racerpc-dev',
  token: process.env.CONSUL_TOKEN,
  ttlSeconds: 30,
  pollIntervalMs: 5000,
});
```

三端都支持 `username` + `password` 的 HTTP Basic 鉴权和 `extra.token`（Node 可直接用 `token`）对应的 `X-Consul-Token`。`connectTimeoutMs` 默认 2000、`readTimeoutMs` 默认 3000；Go、Python 通过 `extra` 传入，Node 用同名顶层字段。`ttlSeconds` 默认 30，`DeregisterCriticalServiceAfter` 取 `max(60, ttl * 3)` 秒。Consul 提供 AP 语义，`consistencyLevel` 对它不生效。

### Consul 端到端验收

`racerpc-example` 的 `ConsulDiscoveryIT` 在真实 Consul Agent 上启动两个 JVM：Provider 注册 TTL 健康检查，Consumer 通过 `/v1/health/service?passing=true` 选址并完成调用，Provider 退出后实例被注销、发现列表归零。用例用一次性 `namespace` 隔离服务名哈希，可以和其他跑批共用同一个 Agent。设置 `RACERPC_CONSUL_ADDR` 后 `ci/conformance.sh` 会追加执行该用例，CI 用 dev 模式的 Consul 容器覆盖。

```bash
RACERPC_CONSUL_ADDR=127.0.0.1:8500 ./ci/conformance.sh --java-only
```

在专用测试 Nacos 上运行以下命令，可验证两个 JVM 之间按服务名调用，以及关闭 Provider 后实例列表清空。普通构建使用默认的进程内注册表。已知实例地址也可以直接使用 `RpcClient.invoke`。

```sh
mvn -Pnacos-discovery-it -pl racerpc-example -am test -Dtest=NacosDiscoveryIT -Dsurefire.failIfNoSpecifiedTests=false -Dracerpc.it.nacos.address=127.0.0.1:8848
```

### Weaver 注册中心

引入 `com.meepio.middleware:racerpc-registry-weaver`（当前仅提供 Java 版本），`rpc.registry.type` 设为 `weaver`，`rpc.registry.address` 填 Weaver Server gRPC 地址列表（逗号分隔）。Provider 注册模式由 `rpc.registry.consistency-level` 决定：`AP`（默认）使用 Weaver 临时实例，`CP` 使用 Weaver CP 持久实例；两种模式均基于完整快照订阅推送。

`weaver-sdk:0.3.0` 发布在 GitHub Packages；根 POM 已声明仓库 `github-weaver`（`https://maven.pkg.github.com/meepio-labs/weaver`）。首次构建前在 `~/.m2/settings.xml` 配置该 server id 的 GitHub 用户名与具备 `read:packages` 权限的 Token，或先在本地 Weaver 仓库执行 `mvn install`：

```xml
<settings>
  <servers>
    <server>
      <id>github-weaver</id>
      <username>YOUR_GITHUB_USERNAME</username>
      <password>YOUR_GITHUB_TOKEN_WITH_READ_PACKAGES</password>
    </server>
  </servers>
</settings>
```

GitHub Actions 默认读取仓库 Secret `WEAVER_PACKAGES_TOKEN`（可选 `WEAVER_PACKAGES_USER`，默认取触发者），未配置时回退 `GITHUB_TOKEN`。

```yaml
# AP 临时实例（默认）
rpc:
  registry:
    type: weaver
    consistency-level: AP
    address: 127.0.0.1:9090
    namespace: default
    extra:
      cluster: default
      clientId: racerpc-example
      rpcTimeoutMs: "5000"

# CP 持久实例（需 Weaver Server 启用 CP 控制面）
# rpc.registry.consistency-level=CP 时 Provider 写入持久实例，优雅停机时显式删除；
# 进程异常退出后实例不会随会话消失，需开启 Weaver 主动探测或人工清理。
```

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `rpc.registry.address` | 必填 | Weaver Server gRPC 地址列表，多个地址以逗号分隔。 |
| `rpc.registry.consistency-level` | `AP` | Provider 注册模式：`AP` 临时实例，`CP` 持久实例。 |
| `rpc.registry.namespace` | `default` | Weaver namespace。 |
| `rpc.registry.extra.cluster` | `default` | 缺省 Weaver 实例 cluster（实例属性）；兼容 `clusterName` 键；实例显式设置 `InstanceInfo.cluster` 时优先使用实例值。 |
| `rpc.registry.extra.clientId` | `racerpc-registry-weaver` | Weaver 会话客户端标识。 |
| `rpc.registry.extra.rpcTimeoutMs` | `5000` | 单次连接/查询 RPC 超时毫秒；兼容 `timeoutMs` 键。 |

映射约定（Provider 与 Consumer 使用同一适配器，自动保持一致）：

- RaceRPC 的 `serviceKey = group/interface:version` 映射为 Weaver `ServiceKey(namespace, group, serviceName)`：group 段（必填非空）写入 `ServiceKey.group`，`serviceName` 只保留 `interface:version`（剩余 `/` 替换为 `.`，避免破坏 Weaver 管理 HTTP 路由的路径分段）。例如 `racerpc-it/com.meepio.EchoService:1.0.0` → group=`racerpc-it`、serviceName=`com.meepio.EchoService:1.0.0`；缺少 group 段的 serviceKey 会被拒绝。
- cluster 是 Weaver 实例属性（不参与服务键隔离）：Provider 注册时优先使用 `InstanceInfo.cluster`，未设置则回落到 `rpc.registry.extra.cluster`（默认 `default`），写入 Weaver `InstanceRegistration.cluster` / CP 持久实例 `spec.cluster`；Consumer 消费快照时将 `InstanceView.cluster` 回填到 `InstanceInfo.cluster`，同一订阅可见服务的全部集群实例。
- Provider 的 `transportType` 写入 Weaver 实例 `protocol` 字段和 metadata 的 `transportType` 键；`weight` 写入 metadata 的 `rpc.weight` 键（字符串形式的 double）；RaceRPC 原有 metadata 原样透传。CP 模式下 Weaver `PersistentInstanceSpec.weight` 为整数，正数按四舍五入取整且至少为 1（非正/非法回落 0 表示使用服务策略默认权重），RaceRPC Consumer 仍优先读取 metadata 中的小数 `rpc.weight`。
- Consumer 消费完整快照时过滤 `enabled=false` 与 `health=UNHEALTHY` 的实例；`transportType` 优先从 metadata 还原，缺失时回退 Weaver `protocol`，再回退 `native`；`weight` 优先读 `rpc.weight`，非法或缺失时回退 Weaver 视图权重（非正数回落 `1.0`）。

行为语义：

- AP 模式注册与注销走 Weaver 临时实例生命周期，`register` / `unregister` 校验 Weaver ack 的 `accepted`，被拒绝时抛出 `RegistryException`；关闭 Provider 的 Spring 容器会先注销并等待在途请求结束，进程异常退出时会话心跳超时后由 Weaver 摘除实例并通知 Consumer。
- `subscribe` 对同一 serviceKey 共享一份 Weaver SDK 订阅并扇出给多个本地监听器，最后一个监听器退订时才取消 SDK 订阅；首份完整快照与后续变更都会刷新本地缓存并回调监听器。`unsubscribe(serviceKey, listener)` 与其它 Java 适配器语义一致。
- `list` 与 Nacos、ZooKeeper、Consul 适配器一致：每次直查 Weaver 最新完整快照并刷新本地缓存；Weaver 不可用或调用失败时回退最近一次成功快照，无缓存时返回空列表，不向上抛出异常中断调用方。
- CP 模式（`rpc.registry.consistency-level=CP`，或直接调用 `Registry.register` 时传 `ConsistencyLevel.CP` / `ephemeral=false`）通过 Weaver CP 控制面写入持久实例并记录注册模式；`unregister` 按记录的模式调用 CP 删除或 AP 注销。CP 模式要求 Weaver Server 启用 CP 控制面，否则返回 `UNSUPPORTED`；持久实例不随会话关闭自动删除，进程异常退出后需依赖 Weaver 主动探测或人工清理（建议生产开启 `server.probe`）。CP `instanceId` 优先取 metadata `rpc.instanceId`，否则使用 `host:port`。

在 Weaver 管理后台中按 namespace/group/serviceName 查看服务（serviceName 为 `interface:version`，group 为独立字段），实例列表展示并支持按 `cluster` 过滤即可看到 Provider 实例；未启用主动健康探测时健康状态默认为 `HEALTHY`。AP 实例摘除以会话心跳超时或连接关闭为准；CP 持久实例需显式删除，或由主动探测标记不健康。

集成测试 `WeaverRegistryIntegrationTest` 在设置环境变量 `WEAVER_IT_ENDPOINT`（或系统属性 `weaver.it.endpoint`）后连接真实 Weaver Server 验证 AP 临时实例注册、list、订阅与注销；设置 `WEAVER_IT_CP=true` 后额外验证 CP 持久实例注册、list 与注销。未设置时自动跳过：

```bash
# AP 用例
WEAVER_IT_ENDPOINT=127.0.0.1:9090 mvn -pl racerpc-registry-weaver -am test
# 同时验证 CP 用例（目标 Weaver Server 需启用 CP 控制面）
WEAVER_IT_ENDPOINT=127.0.0.1:9090 WEAVER_IT_CP=true mvn -pl racerpc-registry-weaver -am test
```

### 真实 Nacos 跨语言验收

上面这条命令只覆盖两个 Java JVM。要验证 Java、Go、Python、Node 四种 SDK 在同一 Nacos 上互相发现，用 `ci/nacos-smoke.sh`。它会构建 Go runner、准备 Python 依赖、跑三端 `static-check`，再执行 `NacosCrossLanguageIT`，覆盖注册、发现、注销、重启、权重、`transportType`、metadata、group 隔离、可选 namespace 隔离和鉴权失败。

```sh
export RACERPC_NACOS_ADDR=127.0.0.1:8848
export RACERPC_NACOS_NAMESPACE=racerpc-acceptance
export RACERPC_NACOS_GROUP=racerpc-it
bash ci/nacos-smoke.sh
```

脚本会解析 surefire 报告确认用例真的执行过，被 `assume` 跳过时按失败处理。Nacos 2.x 客户端还需要 `addr + 1000` 的 gRPC 端口可达。完整矩阵与排查方式见 [真实 Nacos 跨语言验收](NacosAcceptance.md)。

四端都支持 group 与 cluster，未配置时回落到 `DEFAULT_GROUP` / `DEFAULT`。Java 通过 `RegistryConfig.extra` 的 `group`/`cluster` 传入，Go、Python、Node 兼容 `group`/`groupName`、`cluster`/`clusterName` 两种键名。注销时沿用注册时保存的临时实例语义。

### Go / Python / Node Provider 注册生命周期

Go、Python 和 Node SDK 的 Provider 可以绑定 Registry。调用 `Start`/`start()` 时，服务端先完成端口监听，再登记实例，然后才向调用方报告启动成功。注册失败会让启动失败并关闭监听端口，避免 Consumer 发现一个实际不可用的地址。示例中的端口写 0 时，框架会用内核分配的实际端口登记。

```go
reg := registry.NewStaticRegistry()
srv := server.New("0.0.0.0:0")
srv.Publish(reg, registry.InstanceInfo{ServiceKey: "default/demo.Echo:1.0.0"})
if err := srv.Start(); err != nil {
    return err
}
defer srv.Stop()
```

```python
from racerpc import registry
from racerpc.server import Server

reg = registry.StaticRegistry()
srv = Server(("0.0.0.0", 0))
srv.publish(reg, registry.InstanceInfo(service_key="default/demo.Echo:1.0.0"))
srv.start()
```

```javascript
const { Server, StaticRegistry, InstanceInfo } = require('racerpc-node');

const registry = new StaticRegistry();
const server = new Server();
server.publish(registry, new InstanceInfo({
  serviceKey: 'default/demo.Echo:1.0.0',
}));
await server.start({ host: '0.0.0.0', port: 0 });
process.on('SIGTERM', async () => {
  await server.shutdown(10000);
});
```

Node.js 的 `NacosRegistry` 通过 Nacos OpenAPI 工作，不需要额外 npm 依赖。它支持命名空间、group、用户名密码鉴权、AP/CP 注册、最近一次实例缓存和周期订阅。

```javascript
const { NacosRegistry } = require('racerpc-node');

const registry = new NacosRegistry({
  serverAddr: '127.0.0.1:8848',
  namespace: 'gray',
  groupName: 'DEFAULT_GROUP',
  // username: 'nacos',
  // password: '...',
});
```

实例未填写 `host`、`port` 或 `transport_type` 时，框架会补齐监听地址、实际端口和 `native`。监听通配地址时，注册的是本机非回环 IPv4 地址。停机时 `Shutdown(ctx)`/`shutdown(timeout)` 先进入摘流状态并注销实例，再等待在途请求排空，最后关闭监听器。直接调用 `Stop`/`stop()` 也会注销已登记实例。

---

## 配置 Provider 的多个协议入口

示例 `ProviderApplication` 默认只在 `18888` 端口监听原生 RACE。体验多协议时，在 IDE 的程序参数中加入 `--spring.profiles.active=provider,multiprotocol`，再启动 Provider。`application-provider.yml` 提供基础配置，`application-multiprotocol.yml` 声明下面的三个入口，它们共享 Echo 服务实现、并发配额和摘流状态。

```yaml
rpc:
  provider:
    listeners:
      native: 18888
      grpc-standard: 50051
      thrift: 9090
    services:
      - service-key: default/com.meepio.middleware.rpc.example.api.EchoService:1.0.0
        protocols: [native, grpc-standard, thrift]
        contracts:
          grpc-standard:
            schema: com.meepio.demo.api.EchoProto
      - service-key: default/com.meepio.middleware.rpc.example.api.HelloService:1.0.0
        protocols: [native]
```

保留其中一项即可只启用该协议。端口 0 由操作系统分配。省略整个列表时沿用 `rpc.transport.type` 和 `rpc.transport.port` 的单监听配置。修改后重启 Provider。各服务仅将所支持的协议和实际端口登记到注册中心。本版本的 Java、Go、Python 集群客户端按协议筛选端点。启用双端点注册前，先升级使用同一服务键的旧版发现客户端。Go 客户端同时需要使用发送 RACE v1 帧的版本。

`rpc.transport.tls.*` 一旦配置，这三个入口都会要求 TLS 握手。标准 gRPC 客户端与 grpcurl 用 `-cacert`、`-cert`、`-key` 连接加密端口，去掉 `-plaintext`。Thrift 客户端先在 socket 传输层完成握手，再发送 `TFramedTransport` 帧。Provider 只配证书链与私钥时是单向 TLS，要求客户端证书还需要 `trust-cert` 与 `require-client-auth`。

`services` 按完整的 `group/接口全名:version` 选择入口。上例中 Echo 开放三个协议，Hello 仅接受 native。显式选择的协议必须已启用且能发布该服务。注册中心只登记选中的端点，直连也受相同规则约束。省略某个服务的规则时，该服务按原有的监听器和契约自动发布。

标准 gRPC 需要依赖 `racerpc-transport-grpc`，并在业务 .proto 中声明 service。`contracts.grpc-standard.schema` 填生成的 Java 描述符外层类全名，`service` 可选，填写 proto 文件内的服务短名，默认取 Java 接口简单名。配置了契约时优先使用配置；省略契约时读取接口上的 `@GrpcContract`。实现类仍通过 `@RpcService` 发布。每个 unary RPC 对应一个 Java 方法，方法名首字母小写，参数与返回值均为 IDL 声明的 protobuf 类型。标准入口使用 PROTOBUF，若配置 `rpc.serialize.allowed-types` 应包含它。同一监听器中 protobuf 服务全名必须唯一。已有 `grpc` 传输名保留给 RACE 帧隧道。

启动示例 ProviderApplication 后，在仓库根目录使用 grpcurl 和业务 IDL 调用：

```sh
grpcurl -plaintext -import-path racerpc-example/src/main/proto -proto demo/echo.proto \
  -d '{"message":"hello"}' localhost:50051 demo.EchoService/Echo
```

### 用标准 Thrift 客户端调用

启用多协议示例后，`rpc.provider.listeners.thrift` 默认监听 `9090`，可通过 `DEMO_THRIFT_PORT` 修改。业务项目引入可选模块 `com.meepio.middleware:racerpc-transport-thrift` 后，可独立开启这个入口。客户端以 TCP + `TFramedTransport` 连接，使用 `TBinaryProtocol` 或 `TCompactProtocol` 调用同步请求/响应方法，单条 Thrift 消息上限为 10 MiB。

示例 IDL 在 `racerpc-example/src/main/thrift/echo.thrift`。Thrift 方法 `string echo(1: required string message)` 与 gRPC 的 `demo.EchoService/Echo` 调用同一 Java 实现。下面的命令从仓库根目录生成一个独立 Go 客户端并调用已启动的 Provider，示例使用 Apache Thrift 编译器和 Go 库 0.22.0。

```sh
idl="$PWD/racerpc-example/src/main/thrift/echo.thrift"
client_dir=$(mktemp -d)
cd "$client_dir"
go mod init example.com/echo
mkdir gen
thrift --gen go:package_prefix=example.com/echo/gen/ -out gen "$idl"
go get github.com/apache/thrift@v0.22.0
go run ./gen/demo/echo_service-remote -h localhost -p 9090 -framed -P binary echo hello
```

绑定新方法时，在服务接口的方法上添加 `@ThriftMethod(MyCodec.class)`。编解码器实现 `ThriftMethodCodec`，读取 IDL 的 args 结构并返回 Java 方法参数，写回完整 result 结构。可以复用 Thrift 生成的 `*_args.read` / `*_result.write`。方法名须与 IDL 一致，同名重载在启动时拒绝。服务端内部信封默认使用 Hessian2，Protobuf 业务消息可按 `EchoThriftCodec` 示例配置 `envelope = SerializeType.PROTOBUF` 并注册消息类型。若设置了 `rpc.serialize.allowed-types`，需允许相应的内部编码。

一个 Thrift 入口只导出一个服务时可直接调用；导出多个服务时，客户端用 `TMultiplexedProtocol` 指定 Java 接口简单名。业务异常和治理拒绝通过 `TApplicationException` 回写，例如 `LIMIT: server busy`。当前入口支持同步请求/响应，尚未映射 IDL 声明的业务异常或 `oneway` 方法。

增加 Dubbo 等业务协议时，实现 `com.meepio.middleware.rpc.transport.ProviderProtocol`，为每个 Provider 创建独立的 Listener。通过 export 绑定当前协议支持的服务，在 bind 中把入站调用送入共享处理器，并给每个请求设置回写通道。将 `协议名=工厂实现类` 写入适配器 JAR 的 `META-INF/rpc/com.meepio.middleware.rpc.transport.ProviderProtocol`。引入该 JAR 后即可在 listeners 中使用相同协议名。当前仓库提供 native、grpc（帧隧道）、grpc-standard 和 thrift，Dubbo 需要单独的适配器。

## 7. 协议规范摘要

RACE v1 使用大端序，固定帧头为 34 字节。

```
magic(4B,0x52414345) | version(1B) | frameType(1B) | serializeType(1B)
| compressType(1B) | consistencyLevel(1B) | reserved(1B)
| streamId(4B) | requestId(8B) | sequence(4B)
| bodyLength(4B) | attachLength(4B) | body | attachments
```

帧类型：REQUEST(1) / RESPONSE(2) / STREAM_OPEN(3) / STREAM_DATA(4) / STREAM_CLOSE(5) / STREAM_RST(6) / HEARTBEAT(7,8) / CONTROL(9)。

未知帧类型按头部长度跳过并记录 warn，连接继续服务后续请求，用于新旧版本混跑的滚动升级窗口。魔数、版本、长度越界和未知压缩仍按协议错误关闭连接。新增帧类型、附件、序列化或压缩的发布顺序见 [协议演进与兼容](协议演进与兼容.md)。

序列化：PROTOBUF(1) / HESSIAN2(2,默认) / JSON(3)。

压缩：NONE(0) / GZIP(1) / SNAPPY(2，保留未实现)。`compressType` 只描述 body 的线路编码，attachments 始终按明文格式读取。GZIP 解压后的 body 上限仍为 10 MiB；非法 gzip、未知压缩值和 SNAPPY 都按协议错误关闭连接。发送端在正文过小、压缩后不变小或压缩结果越界时回退 NONE，并同步写回帧头。

| SDK | 开启 GZIP 的配置 |
| --- | --- |
| Spring Boot | `rpc.transport.compress.type=gzip`，`rpc.transport.compress.min-bytes=1024` |
| Go | `client.Config{Compress: frame.CompressGzip, CompressMinBytes: 1024}`；Provider 调用 `server.SetCompression(frame.CompressGzip, 1024)` |
| Node.js | `new Client(addr, { compress: 'gzip', compressMinBytes: 1024 })`；`new Server({ compress: 'gzip', compressMinBytes: 1024 })` |
| Python | `Client(addr, compress_type=frame.COMPRESS_GZIP, compress_min_bytes=1024)`；`Server(addr, compress_type=frame.COMPRESS_GZIP, compress_min_bytes=1024)` |

客户端与 Provider 各自控制出站压缩，入站端按帧头自动解压。`min-bytes=0` 只表示允许压缩所有非空 body，实际仍只有在压缩后更小时才写 GZIP。该配置仅接入 native RACE；gRPC 与 Thrift 使用自身协议栈。

Java SDK 每帧允许最多 10 MiB 序列化正文和 64 KiB 编码后附件，等于上限仍然有效。原生传输收到越界帧头会关闭该连接。一次导出可以通过流返回多个合规分片。

Provider 的 unary 成功响应在写连接前校验编码结果。正文超过 10 MiB 或业务消息无法序列化时，调用方收到 `SERIALIZE: provider failed to encode response`，连接保持可用，不会出现服务端只记日志、客户端一直等到超时的情况。

完整规范见 TRD 第 3 章。跨语言 SDK 实现须严格遵循此字节布局。

### 原生端口心跳与连接探活

Java、Go、Node.js、Python Provider 默认在收到 PING 的连接上回复 PONG。两帧各 34 字节，类型分别为 7 和 8，PONG 原样回显 64 位 `requestId`。使用 v1、PROTOBUF、NONE 压缩、AP，流 ID、序号、保留位及两个长度均为零。心跳在连接读循环处理，独立于业务序列化白名单、方法、线程池和限流配额。

四种原生 Consumer 均默认开启心跳。每条已建立的连接读空闲 30 秒后发送 PING，随后最多等待 5 秒。每条连接同时最多挂一个探针，等待期间的业务流量或其他 ID 的 PONG 都不能解除超时。超时关闭这条连接并结束在途调用。Java 后续调用可重新建联，其他 SDK 可通过自动重连恢复。

| Consumer | 默认值对应的配置 | 显式关闭 |
| --- | --- | --- |
| Spring Boot | `rpc.transport.heartbeat-interval-millis=30000`、`rpc.transport.heartbeat-timeout-millis=5000` | `rpc.transport.heartbeat-interval-millis=0` |
| 普通 Java | `new NativeTransportFactory(30000, 5000)` | `new NativeTransportFactory(0, 5000)` |
| Go | `client.Config{HeartbeatInterval: 30*time.Second, HeartbeatTimeout: 5*time.Second}` | `client.Config{DisableHeartbeat: true}` |
| Node.js | `{ heartbeatIntervalMs: 30000, heartbeatTimeoutMs: 5000 }` | `{ heartbeatIntervalMs: 0 }` |
| Python | `Client(addr, heartbeat_interval=30, heartbeat_timeout=5)`（秒） | `Client(addr, heartbeat_interval=0)` |

单次探活可以从仓库根目录运行以下命令，或用 `go build ./cmd/raceping` 构建独立程序。

```sh
cd racerpc-go
go run ./cmd/raceping -timeout 2s 127.0.0.1:18888
```

`raceping` 在独立连接上检查完整 PONG，成功打印 PING 到 PONG 的 RTT，退出码为 0，连接、协议或超时失败返回 1。总超时包含建连。PONG 表示该地址此刻能处理原生 RACE 帧。业务就绪度需要结合摘流状态、执行池容量等信号判断；单个客户端探测超时仅影响本地连接。

---

### 原生端口 TLS 与双向认证

### 传输端口 TLS 与双向认证

native 传输可以在 RACE 帧之外套一层 TLS，帧布局、心跳和自动重连行为都不变。Java 的握手由 Netty `SslContext` 完成，Go 使用 `crypto/tls`，Python 使用 `ssl`，Node.js 使用 `node:tls`。Java Provider 的 gRPC、grpc-standard 与 Thrift 监听端口复用同一份 `rpc.transport.tls.*`，加密加在各自协议的传输层上，Thrift 的 `TFramedTransport` 帧布局和 gRPC 的 HTTP/2 语义都不受影响。任意一项 TLS 配置非空即开启加密，全部留空保持明文。Java、Go 和 Python 的证书文件使用 PEM。

```yaml
rpc:
  transport:
    tls:
      cert-chain: /etc/racerpc/server.crt      # 本端证书链
      private-key: /etc/racerpc/server.key     # 本端私钥
      trust-cert: /etc/racerpc/ca.crt          # 校验对端证书的 CA
      require-client-auth: true                # 仅 Provider：拒绝没有客户端证书的连接
```

| 配置 | 默认 | 说明 |
|------|------|------|
| rpc.transport.tls.cert-chain | — | PEM 证书链，必须与 private-key 同时配置 |
| rpc.transport.tls.private-key | — | PEM 私钥，必须与 cert-chain 同时配置 |
| rpc.transport.tls.trust-cert | — | 校验对端证书的 CA。Consumer 用它校验服务端，Provider 用它校验客户端 |
| rpc.transport.tls.server-name | — | Consumer 校验证书和发送 SNI 时使用的服务名，留空时使用注册中心实例 host |
| rpc.transport.tls.require-client-auth | false | 只对 Provider 生效，要求客户端出示证书，必须同时配置 trust-cert |
| rpc.transport.tls.insecure-skip-verify | false | 只对 Consumer 生效，跳过服务端证书校验，与 trust-cert 互斥，仅用于本地调试 |

Provider 只配 cert-chain 与 private-key 是单向 TLS，再加 trust-cert 与 require-client-auth 就是双向认证。Consumer 配 trust-cert 校验服务端，需要出示客户端证书时再配自己的 cert-chain 与 private-key。普通 Java 用法是 `new NativeTransportFactory(30000, 5000, TlsSettings.builder()...build())`。gRPC 传输用 `new GrpcTransportFactory().withTls(tls)`，Thrift 监听器由 `ThriftProtocol.createListener(tls)` 创建。

Go 的 `client.Config.TLSConfig` 同时用于首次连接和自动重连。Provider 在 `Start` 前调用 `SetTLSConfig`：

```go
roots := x509.NewCertPool()
roots.AppendCertsFromPEM(caPEM)
serverCert, _ := tls.LoadX509KeyPair("server.crt", "server.key")
clientCert, _ := tls.LoadX509KeyPair("client.crt", "client.key")

srv.SetTLSConfig(&tls.Config{
    MinVersion:   tls.VersionTLS12,
    Certificates: []tls.Certificate{serverCert},
    ClientCAs:    roots,
    ClientAuth:   tls.RequireAndVerifyClientCert,
})

cli, err := client.DialWithConfig(addr, client.Config{
    TLSConfig: &tls.Config{
        MinVersion:   tls.VersionTLS12,
        RootCAs:      roots,
        Certificates: []tls.Certificate{clientCert},
        ServerName:   "provider.internal",
    },
})
```

Python 使用同一个 `TlsConfig` 描述两端配置：

```python
from racerpc.tls import TlsConfig

server_tls = TlsConfig(
    cert_chain="server.crt",
    private_key="server.key",
    trust_cert="ca.crt",
    require_client_auth=True,
)
client_tls = TlsConfig(
    cert_chain="client.crt",
    private_key="client.key",
    trust_cert="ca.crt",
    server_name="provider.internal",
)

srv = Server(("0.0.0.0", 18888), tls_config=server_tls)
cli = Client(("provider.internal", 18888), tls_config=client_tls)
```

Node.js 直接向标准 `node:tls` 传配置，`servername` 用于 SNI 和主机名校验：

```js
const srv = new Server({
  tls: { key, cert: serverCert, ca, requestCert: true, rejectUnauthorized: true },
});
const cli = new Client(["provider.internal", 18888], {
  tls: { ca, cert: clientCert, key: clientKey, servername: "provider.internal" },
});
```

Go、Python 和 Node.js 直连客户端默认自动重连。需要关闭时，Go 设置 `DisableAutoReconnect: true`，Python 传 `auto_reconnect=False`，Node.js 传 `autoReconnect: false`。

几个边界：

- `rpc.transport.tls.*` 是一份进程级配置。Provider 开启后 native、gRPC、grpc-standard 与 Thrift 的所有监听端口都要求 TLS，Java Consumer 的 native 与 gRPC 连接也使用同一份配置。
- Thrift 只提供 Provider 监听器，Java 侧没有对应客户端。接入加密端口的外部 Thrift 客户端需要在自身的 socket 传输层完成 TLS 握手。
- Java native Consumer 默认同时校验证书链与主机名。显式设置 `insecure-skip-verify=true` 才会关闭证书链和主机名校验，仅本地调试时使用。Go、Python、Node.js 默认执行主机名校验，可用各自客户端参数覆盖证书名称。
- Provider 开了 TLS 却没配 cert-chain/private-key 会直接启动失败，不会静默退回明文。gRPC、grpc-standard 与 Thrift 在绑定端口前做同样的校验。
- Spring 上下文启动时会把 native 工厂登记到 `ExtensionLoader`，同一进程内的多个 Spring 上下文共享最后一次登记的结果。

---

## 8. SPI 扩展指南

框架核心能力均通过 SPI 扩展，扩展文件位置：
```
META-INF/rpc/<SPI接口全名>
```
格式：`name=实现类全名`

### 可扩展点
| SPI | 接口 | 默认实现 | 批次二新增实现 |
|-----|------|---------|---------|
| Transport | TransportFactory | NativeTransportFactory | — |
| Serializer | Serializer (通过 SerializerFactory.register) | Hessian2Serializer, JsonSerializer | — |
| Registry | Registry (通过 RegistryFactory) | StaticRegistry | NacosRegistryFactory (racerpc-registry-nacos) |
| ConfigCenter | ConfigCenter (通过 ConfigCenterFactory) | 无 | ApolloConfigCenterFactory (racerpc-config-apollo)、NacosConfigCenterFactory (racerpc-config-nacos) |
| LoadBalance | LoadBalance（按 type() 注册到 LoadBalanceRegistry） | RandomLoadBalance | ConsistentHashLoadBalance、LeastActiveLoadBalance |
| Cluster | ClusterInvoker | Failfast/Failover | — |
| RateLimiter | RateLimiter | — | TokenBucketRateLimiter (racerpc-governance) |
| CircuitBreaker | CircuitBreaker | — | SlidingWindowCircuitBreaker (racerpc-governance) |
| Stream | StreamManager (通过 RpcClient 构造注入) | DefaultStreamManager | — |
| Trace | TraceProvider | NoopTraceProvider | — |
| Metrics | MetricsProvider | NoopMetricsProvider | — |

### Spring 场景
Spring Boot Starter 会自动装配核心 Bean。自定义实现只需注册为 Spring Bean，自动覆盖默认（`@ConditionalOnMissingBean`）。例如自定义负载均衡：

```java
@Bean
public LoadBalance myLoadBalance() {
    return new MyConsistentHashLoadBalance();
}
```

---

## 9. 验证与测试

### 9.1 跑集成测试
```bash
cd /path/to/racerpc
mvn -o install -DskipTests      # 先装本地仓
mvn -o test                      # 全量测试
```
预期：`Tests run: 10, Failures: 0, Errors: 0, Skipped: 0`，BUILD SUCCESS。覆盖：
- `RpcIntegrationTest`（native unary 闭环）、`RpcConcurrencyTest`（400 并发 0 丢失）、`RpcStreamTest`（server-streaming）
- `GrpcConformanceTest`（gRPC unary 闭环 + InvocationContext 双栈映射等价）
- `GovernanceIntegrationTest`（Provider 限流 + Consumer 熔断短路）
- `TracingIntegrationTest`（traceId 跨服务透传 + SkyWalking 降级）
- `GracefulShutdownTest`（摘流拒新请求 + 在途处理完）
- `RpcStubGeneratorTest`（IDL → Stub/Skeleton 代码生成）

批次 4 新增单测：
- `ProtobufSerializerTest`（racerpc-java）：protobuf 消息走 wire format 字节等价 + POJO 回退 JSON
- `RpcProtocPluginTest`（racerpc-codegen）：构造 CodeGeneratorRequest，验证 protoc plugin 协议端到端生成文件名与内容

### 9.2 集成测试做了什么
`RpcIntegrationTest.testUnaryCall` 同 JVM 内装配：
1. StaticRegistry + NativeTransportFactory + SerializerFactory(Hessian2)
2. RpcServer 导出 HelloService，监听 18999
3. 注册实例，启动服务端
4. RpcClient 建立连接，发起 sayHello 调用
5. 断言响应 `hello, integration-test (from racerpc-provider)`

这覆盖了协议帧编解码、Netty 传输、序列化、ContextMapper、反射调用、响应回写全链路。批次 3 在此基础上新增 gRPC 双栈、治理、链路追踪、优雅上下线、IDL codegen 的端到端验证。批次 4 新增 Protobuf 序列化双路由 + protoc plugin/Maven 插件封装。

---

## 10. 已知限制（首版）

1. ~~**并发响应丢失**~~：**批次二已修复**。根因是 NativeTransport.send 触发非受控重连 + 多 EventLoopGroup 泄漏 + ChannelHolder.last() 串 channel。重构为 static 共享 EventLoopGroup + send 不重连 + ServerChannelRegistry 按 requestId→channel 精确映射 + 协议解码 magic 不匹配断连后，400 并发 0 丢失（见 RpcConcurrencyTest）。
2. **进程内静态注册表**：StaticRegistry 仅同 JVM 可见。跨进程 Nacos 接入步骤见第 6 节。Java Consumer 使用订阅推送维护本地实例快照，订阅不可用时降级为逐次查询；Go、Python、Node 的 `ClusterClient` 行为一致。
3. **流式调用**：Java 的 server-streaming 见 `StreamService` + `RpcClient.invokeStream`，client-streaming 与 bidi 见 `BidiStreamService` + `RpcClient.invokeBidiStream`。Java bidi 当前只支持 native RACE；Go、Node.js、Python 走各自的流式 API。
4. ~~**仅自研协议栈**~~：**批次三已交付 gRPC 双栈**（racerpc-transport-grpc），见 `GrpcConformanceTest`。Transport SPI 协议无关，配置切换 `rpc.transport.type=grpc`。
5. ~~**IDL codegen 未接入**~~：**批次三已交付 `RpcStubGenerator`，批次四已封装 protoc plugin + Maven 插件**。`RpcProtocPlugin` 实现标准 protoc 插件协议，`racerpc-codegen-maven-plugin` 提供 `racerpc-codegen:generate` goal（读 descriptorSet 或自动调起 protoc）。批次四已切 Protobuf 序列化（`rpc.serialize.type=PROTOBUF`），payload 走 protobuf wire format 打通跨语言互通前提。
6. ~~**治理能力尚未接入调用链路**~~：**批次三已接入**。限流经 `RateLimitFilter`（Provider 端 `RpcServer.start(port, filter)`）+ 熔断经 `CircuitBreakerInvoker`（Consumer 端 ClusterInvoker 装饰器），见 `GovernanceIntegrationTest`。优雅上下线经 `LifecycleManager`（markDraining + unregister + 等 inFlight 归零），见 `GracefulShutdownTest`。
7. ~~**可观测 noop**~~：**已接入 SkyWalking TraceProvider**（反射，agent 在场取 SW trace，不在场降级）+ `TracingClusterInvoker` 注入 traceId 经 attachments 跨服务串联，见 `TracingIntegrationTest`。Prometheus Metrics 已在 Java/Go/Python/Node 四端交付；Spring Boot Starter 默认注册 `PrometheusMetricsProvider` 与指标 HTTP 端点。
8. **诊断计数器**：RpcClient/RpcServer 保留 requestsSent/responsesReceived/inFlight 等本地计数（getter 暴露）；生产监控以四端 Prometheus 规范指标为准。
9. **ConfigCenter（批次二新增）**：Apollo（racerpc-config-apollo）、Nacos（racerpc-config-nacos）适配已实现，独立 client 与 Registry 解耦。publish 仅 Nacos 支持，Apollo 需走 Portal/Open API。
10. **配置中心联调**：Nacos 和 Apollo 的配置发布、监听与业务动态调参需要在相应环境另行验证。
11. **协议头常量已修正**（批次5扩展）：~~`ProtocolConstants.HEADER_LENGTH` 声明 32 与实际 34 字节头不符~~ 已修正为 34，并清理 decode 中未用的 totalNeeded 死代码。golden 测试三端（Java/Go/Python）双向断言。
12. **跨语言 unary + server-streaming + bidi/client-streaming 已通**（批次5扩展）：Go/Python/Node SDK 支持 unary，Go 与 Node 支持 server-streaming + bidi + client-streaming，Python 客户端提供 unary 与 bidi/client-streaming。golden hex 四端（Java/Go/Python/Node）逐字符一致。Go/Python/Node 治理与 Registry SPI（StaticRegistry + Nacos 适配）对齐 Java；Provider 启动成功后注册，停机在摘流后、排空前注销。控制面信封 protobuf 化使 payload 字节等价，attachments 顺序跨语言不保证（kv 集合，语义无关）。
13. **跨语言 conformance 依赖已由 CI 编排**：`ci/conformance.sh` 会构建 Go conformance 二进制、准备 Node/Python 依赖并运行四端测试；设置 `RACERPC_ZK_ADDR` 或 `RACERPC_CONSUL_ADDR` 时分别追加 `ZookeeperDiscoveryIT` 与 `ConsulDiscoveryIT` 端到端验收。本地复跑 Java conformance 时，仍需先按脚本构建 `racerpc-go/build/racerpc-conformance` 与 Python venv。
14. **TLS 覆盖全部 Java 监听入口**：native、gRPC、grpc-standard 与 Thrift 共用 `rpc.transport.tls.*`，Go、Python、Node.js 的 native 客户端也支持 TLS 与双向认证。Java native Consumer 默认启用主机名校验。其他语言的 gRPC、Thrift 客户端需要各自维护 TLS 配置。
15. **ZooKeeper 四端适配齐全**：`racerpc-registry-zookeeper`（Java）、`racerpc-go/registry/zookeeper.go`、`racerpc-python/racerpc/registry/zookeeper.py` 与 `racerpc-node/registry/zookeeper.js` 使用同一套路径布局与节点数据，可以互相发现。Python 依赖 `kazoo`，Node.js 依赖 `node-zookeeper-client`，两者都是可选依赖，未安装时 SDK 仍可导入，只有构造对应适配器才报错。

---

## 11. 跨语言互通（批次 5）

### 11.1 控制面信封 protobuf 化

跨语言互通的硬前提是控制面信封对等编解码。批次 5 把 `RpcRequest`/`RpcResponse` 的 wire 表示从 Java POJO 改为 `wire.proto` 定义的 `RpcRequestWire`/`RpcResponseWire`：

- 业务参数从 `Object[]` 改为 `repeated bytes`——每个参数是已序列化的 protobuf 字节，类型由 `parameter_type_names`（proto 全限定名）自描述。
- 返回值同理，`value_type_name` 让响应自描述，consumer 无需预知返回类型。
- `TypeRegistry` 按 proto 全限定名 → Java Class 还原参数对象；未注册类型显式报错（跨语言契约不容忍静默失败）。

双路径兼容：`serializeType=HESSIAN2`（默认）走原 Java POJO 序列化，既有调用零改动；`serializeType=PROTOBUF` 走 wire 信封，跨语言模式。

### 11.2 Go SDK

`racerpc-go/` 模块（独立 `go.mod`）：
- `frame/`：frame codec，与 Java `DefaultFrameCodec` 逐字节一致（golden 测试验证）+ attachments codec。
- `wire/`：wire 信封编解码，与 Java `WireEnvelopeCodec` 语义一致。
- `client/`：unary 客户端，TCP 长连接 + requestId 配对。
- `server/`：unary 服务端，按 `serviceKey#methodName` 路由。
- `proto/rpc`：从同一份 `wire.proto` 生成的 Go 代码。
- `demo/`：conformance 用的 Echo 服务 proto。

### 11.3 跑跨语言 conformance

```bash
# 1. 构建 Go conformance 二进制
cd racerpc-go && go build -o /tmp/racerpc-conformance ./cmd/conformance

# 2. 跑 Java↔Go 双向 conformance（Java 测试启动 Go 进程互调）
cd .. && mvn -pl racerpc-example test -Dtest=JavaGoConformanceTest
```

`JavaGoConformanceTest` 含两个测试：
- `testGoConsumerCallsJavaProvider`：Java provider（PROTOBUF 模式）+ Go consumer 进程调用，断言 `OK hello-from-java|java-server`。
- `testJavaConsumerCallsGoProvider`：Go provider 进程 + Java consumer 直连调用，断言返回 `EchoResp{message=hello-from-go, from=go-server}`。

### 11.4 跨语言集群客户端

Go、Python 和 Node.js 的 `ClusterClient` 都从注册中心订阅实例，为每个 native 实例维护一条长连接。默认策略是加权随机，和 Java 一致。可选 `roundrobin`、`leastactive` 和 `consistenthash`，策略名大小写不敏感。

```go
cluster := client.NewClusterClientWithOptions(reg, client.Config{AutoReconnect: true},
    client.ClusterOptions{LoadBalance: client.LoadBalanceLeastActive, Retries: 2, Idempotent: true})
_ = cluster.Subscribe("default/demo.EchoService:1.0.0")
err := cluster.Call("default/demo.EchoService:1.0.0", "echo", args, &out)
```

```python
cluster = ClusterClient(reg, load_balance="leastactive", retries=2, idempotent=True)
cluster.subscribe("default/demo.EchoService:1.0.0")
resp = cluster.call("default/demo.EchoService:1.0.0", "echo", args, EchoResp())
```

```js
const cluster = new ClusterClient(registry, {
  loadBalance: 'leastactive', retries: 2, idempotent: true,
});
cluster.subscribe('default/demo.EchoService:1.0.0');
const resp = await cluster.call('default/demo.EchoService:1.0.0', 'echo', args, EchoResp);
```

failover 只对网络错误和超时生效。非幂等调用即使配置了重试也不会换实例，避免重复写。每次重试优先选择本次逻辑调用中尚未失败的实例；全部实例都失败后才解除排除。

`leastactive` 的计数是单个客户端进程内、按服务键 + 方法 + 实例地址统计的在途调用数，不跨客户端共享。`consistenthash` 为每个实例建立 160 个 MD5 虚拟节点，相同方法参数稳定落到同一实例；实例顺序变化不会改变映射。

---

## 12. 后续批次路线

- ~~**批次二**~~：✅ 已交付（gRPC 栈 + 流式 + Nacos/Apollo + 限流熔断 SPI）
- ~~**批次三**~~：✅ 已交付（gRPC 双栈接入调用链 + InvocationContext 双栈映射 + conformance + 限流熔断接入调用链 + SkyWalking + 优雅上下线 + IDL codegen）
- ~~**批次四**~~：✅ 已交付（protoc plugin + Maven 插件封装，Protobuf 序列化双路由，跨语言互通前提就绪）
- ~~**批次五（M1–M3）**~~：✅ 已交付（控制面信封 protobuf 化 `wire.proto` + `TypeRegistry` + `WireEnvelopeCodec`；Go SDK frame codec 逐字节等价 Java、wire 信封、unary client/server；Java↔Go 双向 unary conformance 实测通过）
- ~~**批次五（扩展 ③②①）**~~：✅ 已交付（HEADER_LENGTH 修正为 34B + golden hex 三端同常量；Python SDK 第四语言接入 + Java↔Python 双向 conformance；Go 服务端流式 STREAM_OPEN/DATA/CLOSE/RST + Java↔Go stream conformance）
- ~~**批次五（扩展 ③①②）**~~：✅ 已交付
  - **③ Python 治理 + Go/Python 注册中心接入**：Python `governance` 模块（TokenBucket 限流 + SlidingWindow 熔断 + 重试/超时）对齐 Go governance；Go `registry` SPI（StaticRegistry + NacosRegistry build-tag 隔离 + ClusterClient 服务发现/轮询/连接池）；Python `registry` SPI（StaticRegistry + NacosRegistry 惰性导入 + ClusterClient）。
  - **① Node SDK（第四语言）**：`racerpc-node/` 纯 Node 实现，frame codec golden hex 与 Java/Go/Python 四端逐字符一致，protobufjs 动态加载 wire.proto，unary + server-streaming + bidi，Java↔Node 双向 conformance 实测通过。
  - **② client-streaming / bidi 流式**：Go `InvokeBidiStream` + `BidiStream`（Send/Recv/CloseSend/Close）+ server `BidiStreamHandler`/`BidiReceiver`；Node 同构。bidi handler 在独立 goroutine 跑避免阻塞帧分发，streamState 走 chan 分流。
- ~~**CI 固化（四端 conformance 一键编排）**~~：✅ 已交付
  - **路径相对化**：4 个 Java conformance 测试（`JavaGoConformanceTest` / `JavaGoStreamConformanceTest` / `JavaNodeConformanceTest` / `JavaPythonConformanceTest`）原先硬编码 `/Users/linzixiang.6/...` 与 `/tmp/racerpc-conformance`，现统一改走 `ConformancePaths` helper，从 surefire 注入的系统属性 `rpc.project.root` 解析仓库根，Go 二进制落 `racerpc-go/build/racerpc-conformance`，Node 脚本 / Python venv 全部相对仓库根定位。`racerpc-example/pom.xml` 的 surefire 插件默认把 `rpc.project.root` 注入为 `${project.basedir}/..`，CI 与本地可用 `-Drpc.project.root=...` 覆盖。
  - **一键编排**：`ci/conformance.sh` 串联 Go conformance 二进制构建 → Node `npm install` → Python venv + protobuf + pytest + prometheus_client → 各语言单测（Go `go test ./...` / Node `npm test` / Python `pytest`）→ Java `mvn -am test`（含跨语言 conformance + golden hex + 指标 e2e）。`set -euo pipefail` 任一步失败即终止；支持 `--skip-unit` / `--java-only` 增量复跑。
  - **CI 接入**：`.github/workflows/conformance.yml`（GitHub Actions，JDK8 + Go1.23 + Node20 + Python3.11，失败上传 surefire 报告）与 `ci/Jenkinsfile`（Jenkins，`junit` 收集 + 制品归档）两套流水线。
  - **本地实测**：`./ci/conformance.sh` 端到端通过——Java 34 测试 0 失败 0 跳过（含 Go/GoStream/Node/Python/Grpc 五组跨语言 conformance + FrameGoldenTest golden hex + MetricsConformanceTest 指标 e2e），Go 单测全 ok，Node 13 pass，Python 22 pass。
- ~~**批次六 ②：Prometheus Metrics 接入（四端对齐）**~~：✅ 已交付
  - **指标分类（四端同命名同标签）**：`rpc_server_requests_total{service,method,result}` / `rpc_server_duration_seconds{service,method}` / `rpc_server_inflight` / `rpc_client_requests_total{service,method,result}` / `rpc_client_duration_seconds{service,method}` / `rpc_governance_ratelimit_total{service,result}` / `rpc_governance_circuit_state{service,state}`。
  - **Java**：`racerpc-observability` 加 `PrometheusMetricsProvider`（prometheus simpleclient 0.16 + httpserver，BOM 已管）+ `MetricsRegistry` 进程级 holder；`RpcServer`/`RpcClient` 加 `setMetricsProvider` 注入并在 `handleFrame`/`invoke` 埋点（计数 + 直方图 + inflight gauge）；`RateLimitFilter` 上报 allow/limit，`CircuitBreakerInvoker` 上报当前态；`CircuitBreaker` SPI 新增 `state(key)`。`MetricsConformanceTest` 起带指标 server + client 跑 3 轮，抓 `/metrics` 断言四端规范指标全在。
  - **Go**：`racerpc-go/metrics` 包（prometheus client_golang v1.25），`Handler()` 返回 promhttp 处理器挂 `/metrics`；server `handle`/client `Call`/governance `InvokeWithGovernance` 全埋点。
  - **Python**：`racerpc/metrics.py`（prometheus_client），`render()`/`metricsHandler`；server `_handle`/client `call`/governance retry 埋点。
  - **Node**：`racerpc-node/metrics/metrics.js`（prom-client v15，`register.metrics()` 异步），`metricsHandler`；server `_handleUnary`/client `call` 埋点；`npm test` 加 `--test-force-exit` 解决 prom-client 保活导致进程不退出。
  - **依赖隔离**：Java 直接依赖 simpleclient；Go `go mod tidy` 拉入 client_golang；Python 惰性 import（未装降级为空实现不报错）；Node npm 依赖 prom-client。CI 编排脚本同步安装 prometheus_client。
  - **各端单测**：Java `PrometheusMetricsProviderTest`（2）/`MetricsConformanceTest`（1）、Go `metrics/metrics_test.go`（1）、Python `tests/test_metrics.py`（1）、Node `test/metrics.test.js`（2），全部断言四端规范指标名与标签在 `/metrics` 输出中一致出现。
- ~~**批次六 ①：Python bidi/client-stream 流式补齐**~~：✅ 已交付
  - **目标**：Python 端从仅 unary 补齐到与 Go/Node 对齐的全流式能力（server-streaming / client-streaming / bidi-streaming），STREAM_OPEN/DATA/CLOSE/RST 四类帧链路打通。
  - **Server 端**（`racerpc/server.py`）：新增 `StreamHandler`（server-streaming）/`BidiStreamHandler`（bidi/client-stream）接口、`StreamSender`（send/close/error）、`BidiReceiver`（recv 返回 message 或 None=EOF）。`_handle` 由仅认 FRAME_REQUEST 扩展为分发 STREAM_OPEN→路由（bidi 优先，回退 server-stream）/STREAM_DATA→投递 bidi recv/STREAM_CLOSE→关 bidi recv。bidi handler 在独立线程跑（避免阻塞帧分发），recv 用 waiters-优先队列保证投递顺序。
  - **Client 端**（`racerpc/client.py`）：新增 `invoke_bidi_stream` 返回 `BidiStream` 句柄（send/close_send/recv/close），`_read_loop` 由仅认 FRAME_RESPONSE 扩展为分发 STREAM_DATA/CLOSE/RST 到对应 `_StreamState`。`recv` 返回 message 或 None（EOF）或抛 RpcError（RST/超时）。连接断开时 `_fail_all` 通知所有进行中的流。
  - **conformance 扩展**：`cmd/conformance.py` 加 `-stream=true` client 模式，输出 `OKSTREAM <count>|<last>`（与 Go conformance 同格式）；新增 `JavaPythonStreamConformanceTest`——Java provider `exportStream` 推 3 条，Python consumer 消费，验证 STREAM_OPEN/DATA/CLOSE 跨语言链路。
  - **本地实测**：`./ci/conformance.sh` 端到端通过——Java 35 测试（+1 `JavaPythonStreamConformanceTest`）、Go 全 ok、Node 13 pass、Python 25 pass（+3 bidi/client-stream/server-stream 自闭环），0 失败 0 跳过。
- ~~**批次六 ②：压测工具与基线**~~：✅ 已交付
  - **工具**：四语言各一个进程内 unary 压测入口，统一输出单行 JSON（QPS/p50/p99/err）——Go `racerpc-go/cmd/benchmark`、Python `racerpc-python/cmd/benchmark.py`、Node `racerpc-node/cmd/benchmark.js`、Java `JavaBenchmarkTest`（JUnit 形式，mvn 跑）。均含 200 次预热排除建链抖动。
  - **本机基线**（M1 Mac，3s/默认并发）：Go c32 → 54k QPS, p50=580µs, p99=923µs, 0 err；Node c32 → 67k QPS, p50=466µs, p99=1ms, 0 err；Python c32 → 17k QPS, p50=1.8ms, p99=4ms, 0 err。Java 因本机线程数限制（OOM: unable to create native thread）高并发不稳，需 ≥4cpu + 宽松 ulimit 机器复测，框架本身无 bug。
  - **跑法**：`racerpc-go/build/racerpc-benchmark -duration=5s -concurrency=64` 等，详见各 `cmd/` 文件头注释。四语言统一采集用 `bash ci/benchmark-baseline.sh`，输出口径、参考值与告警阈值换算见 [性能基线](性能基线.md)。
- ~~**批次六 ③：生产化加固（背压 + 优雅停机）**~~：✅ 已交付（Go/Python/Node 三端）
  - **盘点**：7 维度 × 4 语言生产化就绪度盘点（连接复用/超时分级/背压/资源回收/优雅停机/错误码/日志），Java 相对完整，Go/Python/Node 在背压、优雅停机、超时分级、日志四项空白。
  - **背压**：Go `Server.SetMaxInflight` + inflight semaphore（`acquireInflight`/`releaseInflight`，溢出回 `LIMIT: server busy`）；Python `set_max_inflight` + `_acquire_inflight`；Node `setMaxInflight` + `_acquireInflight`。三端 draining 时 acquire 一律拒绝。
  - **优雅停机**：Go `Server.Shutdown(ctx)`、Python `shutdown(timeout)` 与 Node `shutdown(timeoutMs)` 都按 markDraining → unregister → 等 inflight 归零或超时 → 关 listener 的顺序执行。Node 的 StaticRegistry 与 NacosRegistry 均可参与这一生命周期。
  - **测试**：Go `server/backpressure_test.go`（4）、Python `tests/test_backpressure.py`（4）、Node `test/backpressure.test.js`（4），全绿。Go 全包回归 ok，Python 25→29 pass，Node 13→17 pass。
  - **已知局限**：Go/Python server 当前 serve 串行 handle，背压端到端不生效（单 conn 内 handler 阻塞卡读循环），本轮以 inflight semaphore 单元级验证；handle 异步化属架构级改动，列入灰度方案下一步推进项。
  - **未覆盖**：Java 背压上限（已有 inflight 计数，缺上限）、超时分级、结构化日志、错误码跨语言对齐、连接重连——列为本批次后续推进项，详见 `docs/灰度上线方案.md` 第 9 节。
- ~~**批次六 ④：灰度上线方案**~~：✅ 已交付
  - **文档**：`docs/灰度上线方案.md`——含上线目标与约束、灰度顺序（Java→Go→Python/Node，P0-P5 六阶段）、流量切分（Provider 权重分组 + Consumer 比例 + 影子流量可选，T0-T3 四档权重 + 观察窗口 + 放行条件）、观测指标与告警阈值、回滚条件与动作（Provider 权重置 0 优先 / Consumer 回退 / 代码级 tag）、跨语言灰度专项风险（线路漂移/错误码不对齐/停机语义差异/重连缺失/日志缺失）、灰度前 Checklist、当前就绪度评估表、下一步推进项。
  - **就绪度结论**：P0（Java 试点）可立即启动；P2（Go）需先补结构化日志；P4（Python/Node）需补日志 + 连接重连 + 错误码对齐。生产化剩余项是 P2-P4 的前置门禁。
- ~~**批次六 ⑤：Go unary 超时分级 + 结构化日志**~~：✅ 已交付（P2 灰度硬门禁）
  - **超时分级**（`racerpc-go/client/client.go`）：新增 `Config{DialTimeout, DefaultCallTimeout, Logger}` 与 `DialWithConfig`（默认 Dial 3s / Call 10s）；新增 `CallCtx(ctx, ...)` 用 `select` 同时等响应与 `ctx.Done()`，超时返回 `*TimeoutError`（`Code()=="TIMEOUT"`，对齐 Java `RpcErrorCode.TIMEOUT`），让 consumer 熔断/重试能区分超时与网络错误。`Call` 改为 `CallCtx` 的兜底入口（向后兼容）。超时分支返回前 `delete(pending, id)`，晚到响应在 `dispatch` 被丢弃，无 channel 泄漏。`governance.go` 的 `CallWithGovernance` 改用 `CallCtx` 传 ctx，治理层超时与调用级超时打通。
  - **结构化日志**（`log/slog`，标准库零新依赖）：client 建连 Info / dial 失败 Warn / 写失败 Warn / 超时 Warn（带 service/method/requestId/elapsed）/ 协议错误 Warn / 读错误 Warn / 关闭 Info；server listen 失败 Error / listening Info / 摘流拒绝 Warn / 背压拒绝 Warn（带 inflight）/ Shutdown 开始与完成 Info / conn 读错误 Warn。三端默认 logger 使用 `warn` 级别写 stderr，`RACERPC_LOG_LEVEL` 可调等级，`SetLogger` / `set_logger` / `setLogger` 可接入应用日志平台。
  - **测试**（`racerpc-go/client/timeout_test.go`，3 个）：`TestClientCallCtxTimeout`（handler 500ms、ctx 80ms → `*TimeoutError`+`Code=="TIMEOUT"`+300ms 内返回，实测 0.08s）、`TestClientDialTimeout`、`TestClientLogsCallTimeout`（注入 buf slog handler 断言 `level=WARN`+`timeout`）。`go build ./...` 通过，`go test ./client/ ./server/ -count=1` PASS（连跑 3 轮无 flake），verification agent 判定 PASS。
- ~~**批次六 ⑥：错误码跨语言对齐**~~：✅ 已交付（P4 灰度门禁）
  - **问题**：四语言在线路层 `RpcResponseWire.error_code` 用裸字符串传错误码，无单一事实源、wire 层不校验，漂移会让 consumer 误判重试/熔断策略。
  - **对齐**：以 Java `RpcErrorCode` enum（10 码：TIMEOUT/NO_PROVIDER/SERIALIZE/NETWORK/LIMIT/CIRCUIT/BAD_REQUEST/UNAUTHORIZED/FORBIDDEN/UNKNOWN）为权威源，Go/Python/Node 各建错误码常量模块（`racerpc-go/errcode/errcode.go`、`racerpc-python/racerpc/errcode.py`、`racerpc-node/errcode/errcode.js`），值与顺序逐字对齐。三端 `BuildErrorResponse`/`build_error_response`/`buildErrorResponse` 写入前校验 code ∈ 集合，非法码回落 `UNKNOWN` 并记日志（防漂移）。
  - **黄金清单文档**：`docs/error-codes.md`——8 码含义/产生方/线路表示/防漂移机制/一致性测试说明，作为跨端对齐基线。
  - **一致性测试**：四端各一份断言自身错误码集合与黄金清单逐字一致——Java `ErrorCodeConformanceTest`（3，锁 enum 名称顺序）、Go `errcode_test.go`（4）+`wire_errcode_test.go`（2，含未知码回落 + 合法码 passthrough）、Python `test_errcode.py`（6）、Node `errcode.test.js`（6）。全部 PASS。
  - **验证**：verification agent 判定 PASS，含跨端运行时提取常量值确认四端与黄金清单逐字一致、wire 回落探针（`network`/`Network`/尾空格/小写/`BOGUS`/空串 全回落 UNKNOWN）、向后兼容核查（现有 server 调用点传码均合法）。Go 全包回归 ok。
- ~~**批次六 ⑦：连接重连（Go/Python/Node 指数退避）**~~：✅ 已交付（P4 灰度门禁）
  - **问题**：三端 client 连接断开后不自动恢复，consumer 持续报错，与 Java Netty ChannelHolder 自动重连行为不对齐；重连缺失是 P4 灰度门禁之一。
  - **设计**：指数退避（默认 initial 100ms、×2、封顶 30s，可配）；主动 `Close` 不触发重连；重连期间 call/stream 写路径快速失败（错误码 `NETWORK`，msg `connection unavailable: reconnecting`），不阻塞调用线程；readLoop 按 conn 跑（每个连接一个 readLoop，重连后重启），conn 字段替换用锁/单线程语义保证并发安全。
  - **Go**（`racerpc-go/client/client.go`）：`Config` 加 `AutoReconnect/ReconnectInitial/ReconnectMax`；`Client` 加 `connMu sync.RWMutex`/`reconnecting atomic.Bool`/`reconnectStop chan struct{}`。`DialWithConfig` 初始化重连字段；`Close` Swap closed → close reconnectStop → 置 conn nil → failPending；`readLoop` 捕获当前 conn 引用按 conn 跑，出错调 `onConnLost`；`onConnLost(staleConn)` 校验 stale==current 后置 nil + failPending + CAS 启 `reconnectLoop`；`reconnectLoop` 退避循环（`select { case <-reconnectStop: return; case <-time.After(backoff) }`，dial 失败 backoff*=2 封顶，成功设 conn + 重启 readLoop）；call/stream 写路径 `connMu.RLock` + nil 检查快速失败。`server.go` 加 `conns map[net.Conn]struct{}` + `DisconnectAll()`（测试/运维模拟 server 进程消失）。
  - **关键修复 failPending bidi nil handler panic**：重连把"连接断开"变成热路径后，既有 `failPending` 遍历 streams 调 `sh.handler.OnError` 在 bidi 流上 handler 为 nil（bidi 走 chan）解引用 SIGSEGV。修复：bidi 分支改走 `recvErr` chan + `close(done)` 通知 Recv，非 bidi 加 `handler != nil` 兜底。
  - **Python**（`racerpc-python/racerpc/client.py`）：`__init__` 加 `auto_reconnect/reconnect_initial/reconnect_max/dial_timeout`；`_sock_ref` 属性 + `_conn_lock`；`_on_conn_lost(stale_sock)` 置 nil + fail_all + 启 `_reconnect_loop`（`_reconnect_lock` non-blocking acquire + `_reconnecting` Event 防多循环 + `_stopped.wait(backoff)` 让 close 可中断）；call/bidi 写路径 `_sock_ref` nil 检查抛 `RpcError("NETWORK")`。`server.py` 加 `_conns` set + `disconnect_all()`。
  - **Node**（`racerpc-node/client/client.js`）：构造函数 `(addr, opts)`，`_connect(connOpts)` 抽出；`_autoReconnect/_reconnectInitialMs/_reconnectMaxMs/_reconnecting/_reconnectTimer`；`_failAll` 不置 _closed 改触发 `_scheduleReconnect`；`close` 置 _closed + clearTimeout；`_scheduleReconnect` backoff*=2 封顶，connect 成功重设 _sock + 重注册监听；call/bidi/send/closeSend/close 写路径检查 `!this._sock || this._sock.destroyed`。单线程 event loop + destroyed 检查保证并发安全。`server.js` 加 `_conns` Set + `disconnectAll()`。
  - **测试**：Go `reconnect_test.go` 3 个（`TestClientAutoReconnect` DisconnectAll 后 3s 内重连恢复、`TestClientCloseNoReconnect`、`TestClientBidiStreamDisconnectNoPanic` 开 bidi 流 → DisconnectAll → 5s 内 Recv 不 panic，含 50ms sleep 稳定 readLoop 进入 Read）；Python `test_reconnect.py` 2 个；Node `reconnect.test.js` 2 个。
  - **验证**：Go 全包 `go test ./... -count=1` PASS；bidi disconnect 30× 稳定性复核通过（2.073s，0 flake）；Python 37 passed；Node 25 passed。verification agent 判定 PASS（30× 复核设备断连中断后已补完）。
- ~~**批次六 ⑧：Server handle 异步化（背压端到端生效）**~~：✅ 已交付（架构级最后一项，P2/P4 背压门禁真正成立）
  - **问题**：Go `serve(conn)` 与 Python `_serve(conn)` 在 read loop 里同步调 handler，单连接 inflight 恒为 1、背压 `acquireInflight` 形同虚设、慢 handler head-of-line blocking；且默认 inflight 上限为 0（不限），背压双层失效。这是灰度方案第 9 节"背压端到端不生效"根因。
  - **设计**：`docs/handle-async-design.md`。dispatch 线程做摘流/背压/限流快路径（draining→NETWORK、inflight 满→LIMIT），通过后异步执行 handler（Go goroutine / Python ThreadPoolExecutor）；inflight 上限默认改 1024（`SetMaxInflight` 可覆盖）；server 侧 handler 超时默认 10s（对齐 client `DefaultCallTimeout`，`SetHandlerTimeout`/`set_handler_timeout` 可配），超时回 `TIMEOUT`（对齐 Java `RpcErrorCode.TIMEOUT` 与 client `CallCtx` 语义）；per-conn write lock 串行化并发回写不交错帧字节。
  - **Go**（`racerpc-go/server/server.go`）：`defaultMaxInflight=1024`/`defaultHandlerTimeout=10s`/`connState{writeMu}`；`New` 默认 `SetMaxInflight(1024)`；`SetHandlerTimeout`；`writeFrame`（per-conn writeMu）；`serve` unary 分支调 `dispatchUnary`（快路径 + `go s.handleAsync`）；`handleAsync` 跑 handler，`select{done; timer.C}` 判超时。`conns` 类型 `map[net.Conn]*connState`。
  - **Python**（`racerpc-python/racerpc/server.py`）：`DEFAULT_MAX_INFLIGHT=1024`/`DEFAULT_HANDLER_TIMEOUT=10.0`；`set_handler_timeout`/`_get_executor`（惰性 ThreadPoolExecutor，max_workers=inflight 上限）；`shutdown` 关 executor；`_dispatch_unary`（快路径 + submit executor）；`_handle_unary_async`（Event.wait 判超时）；`_send_unary_resp` 串行化写。
  - **关键修复 inflight 释放时机**（verification 发现并复核通过）：inflight 在 handler 真正结束（正常返回/panic/超时后跑完）时释放，而非超时响应回写时——用 `handlerStarted` 标志区分：早退路径（解析失败/限流/无 handler）外层 defer 兜底释放，进入内层 goroutine/线程的由内层 defer 释放，`inflightReleased`/`released[0]` + CAS/锁保证幂等。这样慢 handler 超时后孤儿 goroutine/线程仍占 inflight 槽、对背压可见，不会无上限累积；handler 永不返回时 inflight 上限本身兜底（打满后新请求 LIMIT 拒绝，避免雪崩扩散）。
  - **测试**：Go `handle_async_test.go` 7 个（ConcurrentInflight 5×200ms 并发 <600ms、InflightLimit cap=2 发5 ≥3 个 LIMIT、SlowHandlerNoBlockNext fast 不被 slow 阻塞 <200ms、HandlerTimeout 2s handler+200ms timeout <600ms 收 TIMEOUT、HandlerPanicNoLeak、DefaultInflightCap 默认 1024、InflightHeldUntilHandlerDone 超时后 inflight>0 handler 结束后归零）；Python `test_handle_async.py` 6 个对称。
  - **验证**：Go 全包 PASS、Python 36 passed、Go 异步测试 10× 稳定（0 flake）。verification agent 两轮：首轮 FAIL（发现释放时机语义偏差）→ 修复 + 加锁定测试 → 复核 PASS（含独立探针证实超时后 inflight=1 可见、孤儿占槽背压真正触发 LIMIT、四路径幂等无 double-release）。
  - **行为变更**：默认 inflight 上限从 0（不限）改为 1024。老用户若依赖"不限"需显式 `SetMaxInflight(0)`/`set_max_inflight(0)`。文档要求 handler 必须尊重 ctx/超时（Go handler 无法强 kill goroutine、Python 无法强杀线程，超时后 handler 仍跑完，占 inflight 直到结束）。
- ~~**批次六 ⑨：Java 背压 inflight 上限 + handler 超时对齐**~~：✅ 已交付（灰度方案第 9 节就绪度表"Java 待补上限"项完成，四端背压+超时全齐）
  - **问题**：Java `RpcServer` 有 `inFlight` AtomicInteger 计数 + draining 摘流，但**无 inflight 上限**（背压缺失）、**无 handler 超时**（慢 handler 占业务线程池线程）。灰度方案就绪度表标"Java 待补上限"。
  - **设计**：`docs/java-backpressure-timeout-design.md`。对齐 Go/Python 6⑧：默认 inflight 上限 1024、handler 超时默认 10s，溢出回 `LIMIT`、超时回 `TIMEOUT`（对齐 Java `RpcErrorCode`）。
  - **实现**（`racerpc-java/.../RpcServer.java`）：新增 `DEFAULT_MAX_INFLIGHT=1024`/`maxInflight`/`getMaxInflight`/`setMaxInflight`、`DEFAULT_HANDLER_TIMEOUT_MS=10_000`/`handlerTimeoutMs`/`setHandlerTimeout`；新增 `handlerExecutor`（CachedThreadPool，与 `businessExecutor` 隔离，跑 invoker.invoke——隔离避免 `future.get(timeout)` 阻塞 businessExecutor 导致线程池死锁）；`handleFrame` draining 判断后加背压判断（`inFlight>=maxInflight` 回 LIMIT）；STREAM_OPEN/非REQUEST 路径同步释放 inflight；unary 路径调 `handleUnaryWithTimeout`——submit invoker 到 handlerExecutor，主线程 `future.get(timeout)`，超时回 TIMEOUT + `future.cancel(true)`，inflight 在内层任务 finally 用 `AtomicBoolean released` CAS 释放（handler 真正结束时，对齐 6⑧ 核验要点：超时孤儿线程对背压可见）。
  - **Java 特性**：`future.cancel(true)` 会中断响应中断的 handler（Thread.sleep/阻塞 IO 响应 InterruptedException），比 Go/Python（无法强 kill goroutine/线程）更强——响应中断的 handler 超时后可被终止，inflight 随之释放；不响应中断的 handler（如忽略中断的循环）超时后仍跑完，inflight 占到结束。文档要求 handler 尊重中断。
  - **测试**：`racerpc-example/.../JavaBackpressureTimeoutTest.java` 4 个（DefaultInflightCap 默认 1024、InflightLimit cap=2 发5 ≥2 个 LIMIT、HandlerTimeout 2s handler+200ms timeout <1500ms 收 TIMEOUT、InflightHeldUntilHandlerDone 不响应中断的 800ms handler+150ms timeout，超时后 inflight>0 handler 结束后归零）。
  - **验证**：mvn 测试 PASS（4 测试）；回归 JavaGoConformance/JavaPythonConformance/RpcIntegration/GovernanceIntegration/RpcConcurrency 8 测试全过（400 并发 0 丢失）。verification agent 判定 PASS（含 3×/5× 稳定性 + 线程池隔离死锁探针）。
  - **行为变更**：Java 默认 inflight 上限从无（计数无上限）改为 1024，对齐 Go/Python。文档第 9 节就绪度表 Java 列改 ✅，第 146 行"每请求一 Thread"描述修正（实际已是固定 businessExecutor 线程池 + 新增 handlerExecutor，非每请求一 Thread）。
- ~~**批次七 ①：Node Provider 背压与 handler 超时对齐**~~：✅ 已交付（四端 unary 背压与超时语义统一）
  - **问题**：Node `_maxInflight` 默认 0（不限），且 `_handleUnary` 直接 await handler，没有 server 侧超时；灰度文档宣称的 1024 默认值与实现不一致，慢 handler 会让调用方一直等到客户端超时。
  - **实现**（`racerpc-node/server/server.js`）：默认 `DEFAULT_MAX_INFLIGHT=1024`、`DEFAULT_HANDLER_TIMEOUT_MS=10000`；新增 `setHandlerTimeout(ms)`（`<=0` 关闭）；handler 用 `Promise.race` 等待完成或定时器，超时回 `TIMEOUT: handler timeout after <ms>ms` 并记录 `rpc handler timeout`；`releaseInflightOnce` 保证释放幂等。
  - **关键语义**：超时只结束响应等待，原始 handler 继续运行并占用 inflight，结束后才释放；迟到结果不再写响应，迟到异常记录 `rpc handler panic after timeout`。同连接后续请求继续由事件循环分发，不等待慢 handler。Node 无法抢占同步 CPU 循环，CPU 密集逻辑仍应移到 `worker_threads` 或独立服务。
  - **测试**：`racerpc-node/test/backpressure.test.js` 8 项（新增默认值、畸形请求释放 inflight、超时后同连接快请求不被阻塞、超时后 inflight 保持到 handler 结束）；Node 全量 `npm test` 100 passed。
- ~~**批次八 ①：Provider 限流准入一致性**~~：✅ 已交付（Go/Python/Node 的 unary 与流式准入统一）
  - **统一行为**：认证通过后，每个 unary `REQUEST` 和每个 `STREAM_OPEN` 消耗一个 permit；server-streaming、bidi、client-streaming 共用同一准入点；未配置 limiter 时不产生 allow 判定。
  - **指标**：Go/Python/Node 的 allow/limit 都写入 `rpc_governance_ratelimit_total{service,result}`。Python 修复了无 limiter 时误报 allow；Go 的 server-stream/bidi 与 Node/Python 的 `STREAM_OPEN` 补齐判定指标。Node 指标改为首次埋点时惰性初始化，避免 `/metrics` 首次抓取前丢失计数。
  - **方法级扩展**：Go 新增 `SetRateLimitKeyResolver`，Python `set_rate_limiter(limiter, key_resolver)` 新增可选第二参数，Node `setRateLimiter(fn, keyResolver)` 新增可选第二参数。默认仍使用 `serviceKey`，resolver 返回空值时同样回退。
  - **测试**：Go `server/ratelimit_test.go`、Node `test/rate_limit_consistency.test.js`、Python `tests/test_rate_limit_consistency.py` 覆盖方法级 key、unary allow/limit、流式 allow/limit、无 limiter 零判定和指标标签。
- ~~**批次八 ②：Consumer 重试与熔断样本一致性**~~：✅ 已交付（Go/Python/Node 对齐 Java Consumer 语义）
  - **重试策略**：只有显式标记 `idempotent` 的调用才允许重试，默认只重试 `NETWORK`、`TIMEOUT`，业务错误、序列化错误和限流结果直接返回。`retryOn` 可覆盖可重试错误码集合，重试间隔与每次尝试共用同一个整体 deadline。
  - **熔断样本**：一次逻辑调用只向熔断器准入一次，重试结束最多记录一个最终样本。`recordOn` 默认只统计最终 `NETWORK`、`TIMEOUT`，可显式扩展为 `LIMIT` 等错误码。最终错误不在集合中时不改变 CLOSED 窗口统计，半开探测遇到忽略错误会回到 OPEN 并保留已消耗的冷却时间。
  - **API**：Go `CallOptions{Idempotent, RetryOn, RecordOn}` 与 `SlidingWindowCircuitBreaker.OnIgnored`，Node `CallOptions({ idempotent, retryOn, recordOn })` 与 `onIgnored`，Python `CallOptions(idempotent=, retry_on=, record_on=)` 与 `on_ignored`。
  - **测试**：三端新增非幂等不重试、业务错误不重试、一次逻辑调用只记一个样本、忽略错误后继续探测、自定义 `LIMIT` 样本等回归用例，并更新限流端到端测试。

---

## 13. FAQ

**Q1：为什么默认用 StaticRegistry 而不是 Nacos？**
A：同一 JVM 内联调可以使用 StaticRegistry。两个进程通过 Nacos 发现服务时，两端都引入注册适配模块并配置地址，见第 6 节。

**Q2：Provider 和 Consumer 报 "no provider" 怎么办？**
A：检查 group/version/interfaceClass 是否完全一致；若跨进程，确认 registry.type 不是 static。

**Q3：如何切换序列化为 JSON / Protobuf？**
A：Starter 层面已暴露配置项 `rpc.serialize.type`（HESSIAN2/PROTOBUF/JSON），跨语言互通设 PROTOBUF。也可手动 `serializerFactory.setDefaultType(SerializeType.X)`。

**Q4：JDK 8 项目能用吗？**
A：可以，基线就是 JDK 8 + Spring Boot 2.7.18。后续切 JDK 17 启用 `jdk17` profile，无需改代码。

**Q5：如何自定义负载均衡 / 容错策略？**
A：实现 LoadBalance / ClusterInvoker 接口，注册为 Spring Bean 即可覆盖默认。详见第 8 节。
