#!/usr/bin/env bash
# ci/conformance.sh — 跨语言 conformance 一键编排
#
# 顺序：
#   1. Go：构建 conformance 二进制与 nacos smoke runner（racerpc-go/build/）
#   2. Node：npm install protobufjs
#   3. Python：建 venv 并装 protobuf
#   4. 各语言单测（Go / Node / Python）—— 保证语言内自洽；Go 额外跑 vet 与 nacos 构建标签
#      并跑三端 nacos smoke 的 static-check（不连真实 Nacos）
#   5. Java：mvn test（racerpc-example 跑跨语言 conformance + racerpc-protocol 跑 golden hex）
#   6. ZooKeeper 端到端验收：设置 RACERPC_ZK_ADDR 时跑 ZookeeperDiscoveryIT（真实注册与摘除）
#   7. Consul 端到端验收：设置 RACERPC_CONSUL_ADDR 时跑 ConsulDiscoveryIT（真实注册与注销）
#
# 任一步失败立即退出（set -euo pipefail）。
# 可重入：Go 二进制与依赖增量构建。
#
# 真实 Nacos 验收不在这里跑：用 ci/nacos-smoke.sh（需要真实地址与 namespace）。
# ZooKeeper 集成用例由 RACERPC_ZK_ADDR 控制：设置后跑真实 ZooKeeper 读写，
# 未设置时自动跳过。CI 通过 services.zookeeper 与作业级 env 注入该变量。
# Consul 集成用例同理，由 RACERPC_CONSUL_ADDR 控制。
#
# 用法：
#   ./ci/conformance.sh                # 全量
#   ./ci/conformance.sh --skip-unit    # 跳过语言内单测，只跑跨语言 conformance
#   ./ci/conformance.sh --java-only    # 仅跑 Java mvn test（假定前三步产物已就绪）

set -euo pipefail

# ---------- 路径 ----------
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT"

RUN_UNIT=1
JAVA_ONLY=0
for arg in "$@"; do
  case "$arg" in
    --skip-unit) RUN_UNIT=0 ;;
    --java-only) JAVA_ONLY=1; RUN_UNIT=0 ;;
    -h|--help)
      sed -n '2,20p' "$0"; exit 0 ;;
    *) echo "unknown arg: $arg" >&2; exit 2 ;;
  esac
done

log() { printf '\033[1;34m[ci]\033[0m %s\n' "$*"; }
fail() { printf '\033[1;31m[ci][FAIL]\033[0m %s\n' "$*" >&2; exit 1; }

require() { command -v "$1" >/dev/null 2>&1 || fail "missing required tool: $1"; }
require java
require mvn
require go
require node
require python3

# ---------- 1. Go conformance 二进制 ----------
build_go_conformance() {
  log "building Go conformance binary"
  mkdir -p racerpc-go/build
  ( cd racerpc-go && go build -o build/racerpc-conformance ./cmd/conformance )
  test -x racerpc-go/build/racerpc-conformance || fail "Go conformance binary not produced"
  log "  -> racerpc-go/build/racerpc-conformance"
}

# nacos-smoke runner 由 //go:build nacos 保护，构建时显式带 tag；
# 这样 SDK 升级、签名变化会在 conformance 阶段立刻暴露，但不会连真实 Nacos。
build_go_nacos_runner() {
  log "building Go nacos smoke runner"
  mkdir -p racerpc-go/build
  ( cd racerpc-go && go build -tags nacos -o build/racerpc-nacos-smoke ./cmd/nacos-smoke )
  test -x racerpc-go/build/racerpc-nacos-smoke || fail "Go nacos runner not produced"
  log "  -> racerpc-go/build/racerpc-nacos-smoke"
}

# ---------- 2. Node 依赖 ----------
setup_node() {
  log "ensuring node dependencies (protobufjs, node-zookeeper-client)"
  ( cd racerpc-node && npm install --no-audit --no-fund >/dev/null )
  test -d racerpc-node/node_modules/protobufjs || fail "protobufjs not installed"
  test -d racerpc-node/node_modules/node-zookeeper-client || fail "node-zookeeper-client not installed"
  log "  -> racerpc-node/node_modules ready"
}

# ---------- 3. Python venv ----------
setup_python() {
  log "ensuring python venv"
  if [ ! -x racerpc-python/.venv/bin/python ]; then
    python3 -m venv racerpc-python/.venv
  fi
  racerpc-python/.venv/bin/python -m pip install -q --upgrade pip >/dev/null 2>&1 || true
  racerpc-python/.venv/bin/python -m pip install -q protobuf pytest prometheus_client kazoo >/dev/null
  racerpc-python/.venv/bin/python -c 'import google.protobuf' || fail "protobuf import failed"
  log "  -> racerpc-python/.venv ready"
}

# ---------- 4. 语言内单测 ----------
run_go_unit() {
  log "go test ./... (racerpc-go) [zookeeper=${RACERPC_ZK_ADDR:-skipped}]"
  ( cd racerpc-go && go test ./... )
}

run_go_static() {
  log "go vet ./... (racerpc-go)"
  ( cd racerpc-go && go vet ./... )
}

# registry/nacos.go 由 //go:build nacos 保护，默认构建不会编译它。
# 这里显式编译并跑 nacos 包测试，避免 SDK 升级后该适配层悄悄失效。
run_go_nacos() {
  log "go build -tags nacos ./... + go test -tags nacos ./registry/ (racerpc-go)"
  ( cd racerpc-go && go build -tags nacos ./... && go test -tags nacos ./registry/ )
}

run_node_unit() {
  log "node --test (racerpc-node) [zookeeper=${RACERPC_ZK_ADDR:-skipped}]"
  ( cd racerpc-node && npm test )
}

run_python_unit() {
  log "pytest (racerpc-python) [zookeeper=${RACERPC_ZK_ADDR:-skipped}]"
  ( cd racerpc-python && .venv/bin/python -m pytest -q tests/ )
}

# 三端 smoke runner 的离线自检：验证命令解析、StaticRegistry 兜底可用。
run_nacos_smoke_static() {
  log "nacos smoke static-check (go / node / python)"
  racerpc-go/build/racerpc-nacos-smoke static-check
  ( cd racerpc-node && node cmd/nacos-smoke.js static-check )
  ( cd racerpc-python && .venv/bin/python cmd/nacos_smoke.py static-check )
}

# ---------- 5. Java mvn test（含跨语言 conformance） ----------
run_java() {
  log "mvn test (full reactor, surefire)"
  # -am 拉起 racerpc-example 依赖的子模块；-Dsurefire.failIfNoSpecifiedTests=false
  # 防止某些子模块无匹配测试时报错；rpc.project.root 由 racerpc-example surefire 默认注入，
  # 这里显式再传一次保险。
  mvn -q -am test \
      -Drpc.project.root="$ROOT" \
      -Dsurefire.failIfNoSpecifiedTests=false
}

# 真实 ZooKeeper 端到端验收：Provider 独立 JVM 注册，Consumer 发现并调用，退出后临时节点摘除。
run_zookeeper_discovery_it() {
  if [ -z "${RACERPC_ZK_ADDR:-}" ]; then
    log "zookeeper discovery IT skipped (RACERPC_ZK_ADDR not set)"
    return
  fi
  log "mvn test zookeeper discovery IT [zookeeper=$RACERPC_ZK_ADDR]"
  mvn -q -pl racerpc-example -am test \
      -Pzookeeper-discovery-it \
      -Dtest=ZookeeperDiscoveryIT \
      -Dsurefire.failIfNoSpecifiedTests=false \
      -DfailIfNoTests=false \
      -Dracerpc.it.zookeeper.address="$RACERPC_ZK_ADDR" \
      -Drpc.project.root="$ROOT"
}

# 真实 Consul 端到端验收：Provider 注册 TTL 健康检查，Consumer 按健康实例选址，停机后实例注销。
run_consul_discovery_it() {
  if [ -z "${RACERPC_CONSUL_ADDR:-}" ]; then
    log "consul discovery IT skipped (RACERPC_CONSUL_ADDR not set)"
    return
  fi
  log "mvn test consul discovery IT [consul=$RACERPC_CONSUL_ADDR]"
  mvn -q -pl racerpc-example -am test \
      -Pconsul-discovery-it \
      -Dtest=ConsulDiscoveryIT \
      -Dsurefire.failIfNoSpecifiedTests=false \
      -DfailIfNoTests=false \
      -Dracerpc.it.consul.address="$RACERPC_CONSUL_ADDR" \
      -Drpc.project.root="$ROOT"
}

# ---------- 编排 ----------
if [ "$JAVA_ONLY" -eq 1 ]; then
  log "java-only mode: skipping build/unit, assuming artifacts ready"
  test -x racerpc-go/build/racerpc-conformance || fail "racerpc-go/build/racerpc-conformance missing (run without --java-only first)"
  test -d racerpc-node/node_modules/protobufjs || fail "racerpc-node deps missing"
  test -x racerpc-python/.venv/bin/python || fail "racerpc-python venv missing"
  run_java
  run_zookeeper_discovery_it
  run_consul_discovery_it
  log "DONE (java-only)"
  exit 0
fi

build_go_conformance
build_go_nacos_runner
setup_node
setup_python

if [ "$RUN_UNIT" -eq 1 ]; then
  run_go_unit
  run_go_static
  run_go_nacos
  run_node_unit
  run_python_unit
  run_nacos_smoke_static
fi

run_java
run_zookeeper_discovery_it
run_consul_discovery_it
log "DONE: all conformance stages passed"
