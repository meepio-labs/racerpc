# 真实 Nacos 跨语言验收

这份文档描述如何在真实 Nacos 上验证 RaceRPC 四语言 SDK 的注册与发现行为。离线单测（`ci/conformance.sh`）只能证明适配层参数拼装正确，不能证明目标环境可联通。`ci/nacos-smoke.sh` 用来补上这一层。

## 覆盖范围

| 场景 | 校验内容 |
| --- | --- |
| 注册 | Java、Go、Python、Node 四个 SDK 把同一 `serviceKey` 注册到同一 group，实例数达到 4 |
| 发现 | Go、Python、Node 各自启动独立进程执行 `discover`，按期望实例数与 SDK 集合断言 |
| 权重 | 每个实例的 weight 与注册值一致（含小数权重） |
| 元数据 | `transportType` 与 `metadata.sdk`、`metadata.run` 逐实例比对 |
| 注销 | 关闭 Go 进程的 stdin 触发注销，实例在超时窗口内从列表中消失 |
| 重启 | 重新注册后再次被发现，用于验证客户端重建连接与服务端地址变更 |
| group 隔离 | 同一 `serviceKey` 注册到另一个 group，两个 group 的实例列表互不影响 |
| namespace 隔离 | 配置第二个 namespace 时，同一 `serviceKey` 在两个 namespace 下互不可见 |
| 鉴权 | 开启鉴权的环境用错误凭据注册必须失败 |
| 兜底 | 三端 `static-check` 验证 `StaticRegistry` 在无注册中心时仍可注册、反注册、列举 |

`ci/nacos-smoke.sh` 每次运行都会在 `<group>-<runId>` 下注册实例，run 结束即注销，不会在共享环境留下临时实例。

## 前置条件

- Nacos 2.x。客户端默认还要访问 `addr + 1000` 的 gRPC 端口，容器或网关需要同时放通 `8848` 与 `9848`。
- 目标 namespace 已在控制台创建。Nacos 2.x 不会为未创建的 namespace 提供服务，表现为实例列表恒为空。
- 一个专用 group。脚本默认拒绝 `DEFAULT_GROUP`，避免覆盖共享环境里其他应用的实例。
- Java 8+、Maven 3.9+、Go 1.21+、Node.js 18+、Python 3.9+。
- Python 需要 `nacos-sdk-python<3`（2.x 才有同步 `NacosClient`），脚本会在 `racerpc-python/.venv` 里按需安装；手动安装可用 `pip install "racerpc-python[nacos]"`。装成 3.x 时适配器会直接报错并提示这条版本要求。

## 环境变量

| 变量 | 必填 | 说明 |
| --- | --- | --- |
| `RACERPC_NACOS_ADDR` | 是 | `host:port`，多个地址用逗号分隔，可带 `http://` 前缀 |
| `RACERPC_NACOS_NAMESPACE` | 是 | namespace ID；为空时需显式设置 `RACERPC_NACOS_ALLOW_PUBLIC_NAMESPACE=1` |
| `RACERPC_NACOS_GROUP` | 是 | group 名；等于 `DEFAULT_GROUP` 时需显式设置 `RACERPC_NACOS_ALLOW_DEFAULT_GROUP=1` |
| `RACERPC_NACOS_CLUSTER` | 否 | cluster 名，默认 `DEFAULT` |
| `RACERPC_NACOS_USERNAME` | 否 | 与密码成对出现 |
| `RACERPC_NACOS_PASSWORD` | 否 | 只通过环境变量传入，不出现在命令行 |
| `RACERPC_NACOS_REQUIRE_AUTH` | 否 | 设为 `1` 时额外验证错误凭据被拒绝 |
| `RACERPC_NACOS_NAMESPACE2` | 否 | 指定后额外验证 namespace 隔离 |
| `MAVEN_SETTINGS` | 否 | 自定义 `settings.xml` 路径，适配内网镜像 |

## 运行

```sh
export RACERPC_NACOS_ADDR=127.0.0.1:8848
export RACERPC_NACOS_NAMESPACE=racerpc-acceptance
export RACERPC_NACOS_GROUP=racerpc-it
# export RACERPC_NACOS_USERNAME=...
# export RACERPC_NACOS_PASSWORD=...
bash ci/nacos-smoke.sh
```

开启鉴权的环境：

```sh
RACERPC_NACOS_REQUIRE_AUTH=1 bash ci/nacos-smoke.sh
```

需要两层隔离验证时再加一个 namespace：

```sh
RACERPC_NACOS_NAMESPACE2=racerpc-acceptance-2 bash ci/nacos-smoke.sh
```

脚本依次做四件事：

1. 构建 `racerpc-go/build/racerpc-nacos-smoke`。
2. 准备 `racerpc-python/.venv` 与 `nacos-sdk-python<3`。
3. 跑三端 `static-check`，确认 runner 与 `StaticRegistry` 兜底可用。
4. 用 Maven 跑 `NacosCrossLanguageIT`，再解析 surefire 报告，确认 `Tests run >= 2`、无失败，并按 `RACERPC_NACOS_REQUIRE_AUTH` 校验跳过数。这样能区分“验收真的跑过”和“用例被 assume 静默跳过”。

只跑 Java 侧的两个 JVM 互通（不含跨语言）时，仍可用原有入口：

```sh
mvn -Pnacos-discovery-it -pl racerpc-example -am test \
  -Dtest=NacosDiscoveryIT \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dracerpc.it.nacos.address=127.0.0.1:8848
```

## 四端 group / cluster 配置

Java 通过 `RegistryConfig.extra` 传入，未配置时回落到 `DEFAULT_GROUP` / `DEFAULT`：

```java
Map<String, String> extra = new HashMap<String, String>();
extra.put("group", "racerpc-it");
extra.put("cluster", "DEFAULT");
RegistryConfig config = new RegistryConfig()
        .setType("nacos")
        .setAddress("127.0.0.1:8848")
        .setNamespace("racerpc-acceptance")
        .setExtra(extra);
```

Go、Python、Node 使用同一个语义，键名兼容 `group`/`groupName` 与 `cluster`/`clusterName`：

```go
reg, err := (&registry.NacosRegistryFactory{}).Create(registry.RegistryConfig{
    Type: "nacos", Address: "127.0.0.1:8848", Namespace: "racerpc-acceptance",
    Extra: map[string]string{"group": "racerpc-it", "cluster": "DEFAULT"},
})
```

```python
from racerpc.registry import RegistryConfig
from racerpc.registry.nacos import NacosRegistryFactory

registry = NacosRegistryFactory().create(RegistryConfig(
    type="nacos", address="127.0.0.1:8848", namespace="racerpc-acceptance",
    extra={"group": "racerpc-it", "cluster": "DEFAULT"},
))
```

```javascript
const { NacosRegistry } = require('racerpc-node');

const registry = new NacosRegistry({
  serverAddr: '127.0.0.1:8848',
  namespace: 'racerpc-acceptance',
  groupName: 'racerpc-it',
  clusterName: 'DEFAULT',
});
```

注销时会沿用注册时保存的临时实例语义（AP 为临时实例、CP 为持久实例）。持久实例必须先注册再注销，否则 Nacos 返回实例不存在。

## 常见失败

| 现象 | 原因 | 处理 |
| --- | --- | --- |
| `NacosCrossLanguageIT` 全部 skipped | 未传 `-Dracerpc.it.nacos.address` 或环境变量为空 | 按上面的环境变量导出后重跑 |
| 注册返回 403 或无权限 | 目标开启鉴权但未提供凭据，或凭据错误 | 设置用户名密码；确认账号在该 namespace 有写权限 |
| 注册成功但列表恒为空 | namespace 未创建，或 group/cluster 不一致 | 在控制台创建 namespace；四端使用同一 group 与 cluster |
| 连接超时且只有 8848 可达 | Nacos 2.x 客户端需要 gRPC 端口 | 放通 `9848`（客户端）与 `9849`（服务端间） |
| 注销后实例仍在列表 | 注销使用了与注册不同的 cluster 或临时实例语义 | 升级到包含本次适配的版本；注销时复用注册实例 |
| 脚本报 group 不允许 | 默认禁止 `DEFAULT_GROUP` | 换专用 group，或显式设置 `RACERPC_NACOS_ALLOW_DEFAULT_GROUP=1` |

## 当前验证状态

本次改动在本地完成了 Go、Python、Node 的离线单测与 `static-check`，以及 `racerpc-registry-nacos` 的 Java 编译与离线单测。仓库维护者尚未在真实 Nacos 目标环境执行 `ci/nacos-smoke.sh`，因此跨语言联通结论需要以该脚本的实际输出为准。
