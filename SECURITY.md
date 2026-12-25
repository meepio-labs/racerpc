# 安全策略

## 支持的版本

安全修复只面向当前主线，`1.1.x` 是现行维护版本。更早版本通过升级获取修复。

| 版本 | 支持状态 |
| --- | --- |
| 1.1.x | 接收修复 |
| 1.0.x | 仅提供升级指引 |

## 报告漏洞

使用仓库 Security 页的 **Report a vulnerability** 入口提交，该入口会创建仅维护者可见的 Security Advisory 草稿。

不要在公开 issue、讨论区或 PR 中披露漏洞细节。

报告里尽量包含以下信息。

- 受影响模块与版本，例如 `racerpc-java`、`racerpc-protocol`、`racerpc-go`、`racerpc-node`、`racerpc-python`
- 复现步骤或最小复现代码
- 影响面判断，例如远程代码执行、请求伪造、越权访问、拒绝服务
- 已知的缓解措施

## 处理流程

1. 收到报告后 3 个工作日内确认并回复。
2. 在 Security Advisory 中与报告人确认影响范围与修复方案。
3. 修复版本发布后公开 Advisory，并在 `CHANGELOG.md` 中记录。

## 部署侧安全默认值

框架的通信安全默认值面向内网快速验证，生产部署需要显式开启以下配置。

- `rpc.security.require-auth` 默认 `false`。未配置 `Authenticator` 时服务端只打印告警并放行流量。
- `TlsSettings` 各项全为空时，连接按明文传输建立。
- 注册中心凭据通过 `rpc.registry.username` 与 `rpc.registry.password` 注入，不要提交到代码仓库。

## 范围

以下内容属于本项目的安全范围。

- RACE 帧编解码与协议解析，含越界长度、伪造长度、半包与错帧处理
- 序列化实现与反序列化路径
- 认证、鉴权、TLS 与凭据处理
- 注册中心上报与实例发现过程中的实例信任
