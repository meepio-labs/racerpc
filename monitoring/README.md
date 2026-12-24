# RaceRPC 方法监控

## 接入

1. 在使用 RaceRPC Spring Boot Starter 的 Provider 和 Consumer 上启用指标。每个进程使用一个可被 Prometheus 抓取的端口。

   ```yaml
   rpc:
     metrics:
       enabled: true
       port: 9464
   ```

   在程序化接入的应用中，创建一个 `PrometheusMetricsProvider`，传给同进程的 `RpcServer.setMetricsProvider` 和 `RpcClient.setMetricsProvider`，调用 `startHttpServer(9464)`，退出时关闭返回的 HTTPServer。

2. 访问 `curl http://127.0.0.1:9464/metrics`。将 [prometheus.yml](prometheus.yml) 的目标替换为真实的 Provider 和 Consumer 指标地址，保持 job 名为 `racerpc`。本机可运行 `prometheus --config.file=monitoring/prometheus.yml`。检查 Prometheus 中 `up{job="racerpc"}` 为 1。
3. 在 Grafana 添加指向该 Prometheus 的数据源，将数据源的 scrape interval 设为对应的采集周期（示例为 5s）。在 Dashboards → Import 导入 [racerpc-methods.json](racerpc-methods.json)，从顶部选择数据源、采集实例、服务和方法。

## 排查慢接口

在同一个服务端实例上同时选择导出和查询方法。先只发普通查询取得基线，再持续发慢导出并保持查询流量。如果导出的在途请求升高、查询的排队 P99 同时升高，而查询的服务端处理 P99 接近基线，时间主要花在等待业务线程。切换到调用方实例或选择全部实例可查看端到端耗时。不同 P99 来自不同分布，请分别对照趋势。

| Java 服务端指标 | 统计口径 |
| --- | --- |
| `rpc_server_method_inflight{service,method}` | 已接纳的普通请求，包括排队和执行。已超时但仍在执行的业务继续占用名额。 |
| `rpc_server_queue_wait_seconds{service,method}` | 从提交到业务线程开始执行的耗时直方图，每个开始执行的普通请求记一次。 |
| `rpc_server_overload_rejections_total{service,method}` | 服务端准入返回 LIMIT 的普通请求，包括并发配额、队列已满和准入插件显式返回 LIMIT。 |

面板中的实例是 Prometheus 的采集地址。新指标覆盖 Java Provider 的 unary 调用，Java、Go、Node.js、Python 客户端均传递方法名。未配置方法配额时，老客户端缺少路由附件的请求在接纳指标中计入 `unknown/unknown`。启用配额后，这类请求在入队前从请求体解析方法，按实际方法计数；如果实例已满，直接拒绝并计入 `unknown/unknown`。新指标的 service 和 method 仅使用服务端已暴露的组合。在途数是采集时的瞬时值，短于采集间隔的尖峰请同时参考排队直方图。直方图 P99 是所选窗口内的桶估算值。

## 慢方法并发配额

在 Java Provider 的 Spring Boot 配置中指定完整服务键、方法名和正整数配额。例如，允许单个实例同时接纳两个导出请求。

```yaml
rpc:
  governance:
    method-limits:
      - service-key: "default/com.example.OrderService:1.0.0"
        method: exportReport
        max-inflight: 2
```

程序化接入可在启动前调用 `server.setMethodMaxInflight("default/com.example.OrderService:1.0.0", "exportReport", 2)`。同一服务键的同名重载共享配额，不同服务键分别计数。配额覆盖排队和执行，业务真正退出后释放。实例全局上限仍由 `setMaxInflight` 控制，默认 1024。任一上限已满时，新的 unary 请求在提交业务线程池前收到 `LIMIT`。

导出与查询仍共享业务线程和下游连接池。按查询需要的容量为这些资源留出余量，再用实际请求大小、下游耗时和并发数校准配额。多个慢方法可能同时打满各自的配额，设置时应合并考虑。

## Java unary 调用和治理指标

| 指标 | 如何解读 |
| --- | --- |
| `rpc_client_logical_calls_total{service,method,outcome}`、`rpc_client_logical_duration_seconds` | 在 Java Consumer 按用户看到的调用统计最终结果与总耗时。一次重试成功的操作记一次成功。 |
| `rpc_client_attempts_total{service,method,outcome}` | 同一次操作重试一次会产生两个尝试。服务发现直接返回 NO_PROVIDER 时没有尝试。本地限额拒绝也会产生尝试。 |
| `rpc_governance_circuit_state{service,state}` | 四端统一的熔断状态，当前状态为 1，其余状态为 0。Java 方法级规则把方法编码进 service，形如 `服务键#方法名`。 |
| `rpc_consumer_circuit_state{service,method,state}` | Java Consumer 规则的按方法明细，当前状态为 1，其余状态为 0。接口级规则的 method 为 `*`。 |
| `rpc_governance_ratelimit_total{service,result}` | 四端统一的限流判定次数，result 为 `allow` 或 `limit`。Java 由 Sentinel 准入规则上报。 |
| `rpc_consumer_circuit_rejections_total{service,method}` | 本地熔断短路次数。一次短路对应零次远端尝试。 |
| `rpc_consumer_fallback_total{service,method,reason,outcome}` | 本地降级执行次数。reason 为触发的 RPC 错误码，outcome 为 success 或 failure。降级成功也计入逻辑调用成功。 |
| `rpc_server_outcomes_total{service,method,outcome}` | Java Provider 生成的 unary 最终结果，含入队前拒绝和业务超时。成功为 success，错误使用 RPC 错误码。 |
| `rpc_server_admission_rejections_total{service,method,reason}`、`rpc_server_rejection_seconds` | 准入拒绝次数及从准入检查到提交拒绝响应的耗时。 |
| `rpc_server_service_inflight{service}`、`rpc_server_queue_depth` | 接口已占用配额和业务队列等待数。 |
| `rpc_server_connections{protocol}` | Java Provider 各入口建立的连接数。gRPC 从传输握手完成开始计数。 |

旧的 `rpc_server_duration_seconds` 继续记录业务线程实际处理时间。业务收到中断后继续工作时，`rpc_server_outcomes_total` 已计一次 TIMEOUT，在途数要等实际退出才下降。完成次数、尝试次数与拒绝次数分别计算，不能相加作为调用总数。

## 本地验收

在仓库根目录运行以下命令。对照用例让导出占满业务线程并等待 200 ms，观察查询排队。隔离用例先预热并采样 400 次查询，再让两个导出一直占住名额，在同一条 TCP 连接上分 100 批交错发送 400 个额外导出和 400 个查询。用例要求导出全部收到 `LIMIT`、查询全部成功，两组 P99 均在门槛以内，且已入队的导出仍只有两个。解除阻塞后验证导出可以再次成功。

```sh
mvn -pl racerpc-example -am test -Dtest=MethodLoadMetricsTest -Dsurefire.failIfNoSpecifiedTests=false
```

两组门槛默认各为 50 ms，可在命令后追加 `-Dracerpc.test.queryP99Ms=20 -Dracerpc.test.limitP99Ms=10` 设定环境目标。延迟从客户端发起到收到并解析响应，按每组样本的第 99 百分位计算。

多协议联合验收使用 `ProviderProtocolsTest#allThreeProtocolsShareQuotaWhileQueriesMeetTarget`。它在同一 Provider 上让 native、标准 gRPC、Thrift 各发一个调用，占满慢方法的三个并发名额，给查询留出业务线程，再从三个入口分别发送 100 次超额请求，同时测量同一接口另一个方法的客户端 P99。中断后配额的释放时机由 `MethodLoadMetricsTest#timedOutExportHoldsMethodSlotUntilItReturns` 验证。
