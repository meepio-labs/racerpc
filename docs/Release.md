# 发布流程

四套 SDK 共用一个版本号，发版流程以 Git tag 为起点。

## 版本号位置

| SDK | 文件 |
| --- | --- |
| Java | 根 `pom.xml` 与各模块 `pom.xml` 的 `<parent>` 版本 |
| Node.js | `racerpc-node/package.json` |
| Python | `racerpc-python/pyproject.toml` |
| Go | 由 tag 决定，模块路径为 `github.com/meepio-labs/racerpc/racerpc-go` |

发版前把上面几处改成同一个版本号，并在 [CHANGELOG.md](../CHANGELOG.md) 追加条目。

## 打 tag 并产出制品

```bash
git tag -a v1.1.0 -m "RaceRPC 1.1.0"
git push origin v1.1.0
```

tag 推送后 [release.yml](../.github/workflows/release.yml) 会构建 Java jar、Python sdist/wheel、npm tgz，创建同名 GitHub Release 并挂上这些制品。Release 正文由 GitHub 自动生成的变更说明填充。

## 版本线与分支策略

发布以 tag 为锚点，主干只保留 `main` 一条线，不设常驻的 release 分支。当前是单维护者加四语言同仓，长期维护分支的回合成本高于它带来的隔离收益。

需要从 tag 拉 `release/<major>.<minor>.x` 分支的情况同时满足两条才会发生。

- 已发布版本还要出补丁
- `main` 已经开始下一个次版本的功能开发

这种分支只接受修复，版本号按补丁位递增，修复同时回合到 `main`。

## 什么情况才发版

判断标准是有没有影响制品的内容。

| 改动范围 | 是否发版 |
| --- | --- |
| Java 模块源码、`racerpc-go/`、`racerpc-node/`、`racerpc-python/racerpc/` | 发版 |
| CI、仓库治理文件、文档 | 不发版 |

`1.1.0` 之后的提交全部属于第二类，四端源码零变化，产物与 `1.1.0` 完全一致，因此不追加 `1.1.1`。

## 已发布 tag 的约定

- tag 推送后不移动、不删除。制品校验和与 Go 模块在 `sum.golang.org` 上的记录都绑定在提交上，移动 tag 会让下游校验失效。
- 从旧 tag 重新出包时需要留意，`v1.1.0` 指向 `1944c22`，早于 `racerpc-bom` 补上 `distributionManagement` 的提交（#92）。在该 tag 上执行 `mvn package` 正常，执行 `mvn deploy` 会失败。要从这个版本重新发布，基于 tag 之后的 `main` 构建。

## 发布到软件仓库

在 Actions 页面手动触发 `release` workflow，选择 `publish` 目标。

| 目标 | 需要的 Secret | 去向 |
| --- | --- | --- |
| maven-github | 无，使用内置 GITHUB_TOKEN | https://maven.pkg.github.com/meepio-labs/racerpc |
| npm | `NPM_TOKEN` | https://www.npmjs.com/package/racerpc-node |
| pypi | 无，走 Trusted Publishing | https://pypi.org/project/racerpc-python/ |

PyPI 走 Trusted Publishing，需要在 PyPI 项目的 Publishing 设置里把本仓库的 `release.yml` 登记为 trusted publisher，之后仓库里不需要保存 PyPI token。npm 仍使用带 publish 权限的 granular token，写入仓库 Secret `NPM_TOKEN`。

Go 模块按 tag 直接可下载，没有额外的发布步骤。

## 消费 GitHub Packages 上的 Java 制品

在 `~/.m2/settings.xml` 配置仓库与凭据，然后在业务工程里引入 `racerpc-bom` 与所需模块。

```xml
<settings>
  <servers>
    <server>
      <id>github</id>
      <username>你的 GitHub 账号</username>
      <password>具有 read:packages 权限的 token</password>
    </server>
  </servers>
</settings>
```

在业务工程的 `pom.xml` 中声明该仓库地址 `https://maven.pkg.github.com/meepio-labs/racerpc`。
