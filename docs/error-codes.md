# RaceRPC（飞驿）错误码跨语言黄金清单

> 版本：v1.0  日期：2026-11-13
> 权威来源：Java `com.meepio.middleware.rpc.RpcErrorCode` enum。Go/Python/Node 各自的 errcode 模块必须与之逐字对齐。

## 错误码集合（10 个，顺序固定）

| 码 | 含义 | 典型产生方 |
|---|---|---|
| `TIMEOUT` | 调用级超时（consumer 侧等待响应超时） | consumer |
| `NO_PROVIDER` | 注册中心无可用 Provider | consumer |
| `SERIALIZE` | 序列化/反序列化失败 | 双向 |
| `NETWORK` | 网络层错误（连接断开、draining 摘流） | 双向 |
| `LIMIT` | 限流/背压命中（inflight 满或令牌桶耗尽） | provider |
| `CIRCUIT` | consumer 端熔断开路短路 | consumer |
| `BAD_REQUEST` | 请求非法（方法不存在、参数解析失败） | provider |
| `UNAUTHORIZED` | 调用方身份认证失败（缺失或非法 token） | provider |
| `FORBIDDEN` | 调用方已认证但无权访问该服务/方法 | provider |
| `UNKNOWN` | 业务异常或未归类错误 | 双向 |

## 线路表示

错误码通过 `RpcResponseWire.error_code` 字段以**大写下划线 ASCII 字符串**传输。
`has_error=true` 时 `error_code` 必填且必须 ∈ 上表。

## 防漂移机制

各端 `BuildErrorResponse`/`build_error_response`/`buildErrorResponse` 在写入前校验 code ∈ 集合，
未知码回落 `UNKNOWN` 并记日志。新增/改名码必须同时改：
1. Java `RpcErrorCode` enum
2. Go `racerpc-go/errcode/errcode.go`
3. Python `racerpc-python/racerpc/errcode.py`
4. Node `racerpc-node/errcode/errcode.js`
5. 本文档表格

## 一致性测试

各端单测断言自身错误码集合与本清单一致；`ci/conformance.sh` 在端到端回归里顺带触发。
任一端漂移则对应单测失败。Go 端额外提供 `errcode.All` 供跨端程序化比对（如未来加 CI 跨端断言）。
