# 参与贡献

## 环境

| 语言 | 版本 | 说明 |
| --- | --- | --- |
| Java | JDK 8 | 编译目标为 Java 8，用高版本 JDK 编译会碰插件与字节码问题 |
| Go | 1.26 | 以 `racerpc-go/go.mod` 的 `go` 指令为准 |
| Node.js | 20 | |
| Python | 3.11 | |

## 分支与提交

- 从 `main` 拉分支，命名用 `feat/<主题>`、`fix/<主题>`、`docs/<主题>`、`chore/<主题>`
- 提交信息用 Conventional Commits 前缀，`feat:`、`fix:`、`perf:`、`refactor:`、`test:`、`docs:`、`chore:`
- 一个 PR 只做一件事，标题与提交信息保持同一主题

## 本地验证

改 Java：

```bash
mvn -B -DskipTests package
mvn -B -pl racerpc-example -am test
```

改 Go：

```bash
cd racerpc-go && go vet ./... && go test ./...
cd racerpc-go && go build -tags nacos ./...
```

改 Node：

```bash
cd racerpc-node && npm install && npm test
```

改 Python：

```bash
python3 -m venv racerpc-python/.venv
racerpc-python/.venv/bin/python -m pip install protobuf pytest
racerpc-python/.venv/bin/python -m pytest -q tests/
```

跨语言改动跑完整 conformance，这一条覆盖四端互通：

```bash
bash ci/conformance.sh
```

ZooKeeper 与 Consul 的端到端用例由 `RACERPC_ZK_ADDR`、`RACERPC_CONSUL_ADDR` 控制，未设置时自动跳过。

## 提 PR 前

- `conformance` 检查必须为绿，它跑的是四端单测加跨语言互通
- 有行为变化的改动在 `CHANGELOG.md` 的 Unreleased 段落补一条
- 协议帧布局、错误码有变化时同步更新 `docs/协议演进与兼容.md` 与 `docs/error-codes.md`
- 四端共享的协议行为要四端同改，不接受单端先改再补其他语言

## 代码约定

- 保持 Java 8 语法，`maven.compiler.target` 是 `8`
- 新增第三方依赖在 PR 描述里说明用途与体积影响
- 异常走 `RpcException` 的错误码体系，不要抛裸 `RuntimeException` 到调用方
- 可观测能力通过 `MetricsProvider`、`TraceProvider`、`LoggingProvider` 扩展，不要在核心链路直接 `System.out`

## 许可证

项目使用 Apache License 2.0，提交的代码视为以同一许可证授权。
