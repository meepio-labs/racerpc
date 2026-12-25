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

## 发布到软件仓库

在 Actions 页面手动触发 `release` workflow，选择 `publish` 目标。

| 目标 | 需要的 Secret | 去向 |
| --- | --- | --- |
| maven-github | 无，使用内置 GITHUB_TOKEN | https://maven.pkg.github.com/meepio-labs/racerpc |
| npm | `NPM_TOKEN` | https://www.npmjs.com/package/racerpc-node |
| pypi | `PYPI_API_TOKEN` | https://pypi.org/project/racerpc-python/ |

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
