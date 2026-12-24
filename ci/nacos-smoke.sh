#!/usr/bin/env bash
# ci/nacos-smoke.sh — 真实 Nacos 跨语言验收编排（Java / Go / Python / Node）
#
# 与 ci/conformance.sh 的分工：conformance 跑离线单测与跨语言帧兼容，
# 本脚本只做“连真实 Nacos”的验收，覆盖注册、发现、注销、重启再发现、
# 权重、transportType、metadata、group 隔离与鉴权负向。
#
# 必填：
#   RACERPC_NACOS_ADDR=host:port[,host:port]   Nacos HTTP 端口；2.x 客户端还需放通 gRPC 端口（默认 addr+1000）
#   RACERPC_NACOS_NAMESPACE=<namespaceId>      指向环境中已存在的 namespace
#   RACERPC_NACOS_GROUP=<groupName>            不要用 DEFAULT_GROUP，避免污染共享环境
# 可选：
#   RACERPC_NACOS_CLUSTER=<cluster>            默认 DEFAULT
#   RACERPC_NACOS_USERNAME / RACERPC_NACOS_PASSWORD  必须成对出现，密码只走环境变量
#   RACERPC_NACOS_REQUIRE_AUTH=1               目标开启鉴权时设置，额外验证错误凭据被拒绝
#   RACERPC_NACOS_NAMESPACE2=<namespaceId>     指定后额外验证 namespace 隔离
#   RACERPC_NACOS_ALLOW_PUBLIC_NAMESPACE=1     允许 namespace 为空（public）
#   RACERPC_NACOS_ALLOW_DEFAULT_GROUP=1        允许 group 为 DEFAULT_GROUP
#   MAVEN_SETTINGS=<path>                      自定义 settings.xml
#
# 每次运行都会在 <group>-<runId> 下注册实例，结束后自动注销，不会残留临时实例。

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT"

log() { printf '\033[1;34m[nacos]\033[0m %s\n' "$*"; }
fail() { printf '\033[1;31m[nacos][FAIL]\033[0m %s\n' "$*" >&2; exit 1; }
require() { command -v "$1" >/dev/null 2>&1 || fail "missing required tool: $1"; }

require java
require mvn
require go
require node
require python3

ADDR="${RACERPC_NACOS_ADDR:-}"
NAMESPACE="${RACERPC_NACOS_NAMESPACE:-}"
GROUP="${RACERPC_NACOS_GROUP:-DEFAULT_GROUP}"
CLUSTER="${RACERPC_NACOS_CLUSTER:-DEFAULT}"
USERNAME="${RACERPC_NACOS_USERNAME:-}"
PASSWORD="${RACERPC_NACOS_PASSWORD:-}"
REQUIRE_AUTH="${RACERPC_NACOS_REQUIRE_AUTH:-0}"
NAMESPACE2="${RACERPC_NACOS_NAMESPACE2:-}"

[ -n "$ADDR" ] || fail "RACERPC_NACOS_ADDR is required (e.g. 127.0.0.1:8848)"

if [ -z "$NAMESPACE" ] && [ "${RACERPC_NACOS_ALLOW_PUBLIC_NAMESPACE:-0}" != "1" ]; then
  fail "RACERPC_NACOS_NAMESPACE is required; set RACERPC_NACOS_ALLOW_PUBLIC_NAMESPACE=1 to accept the public namespace"
fi

if [ "$GROUP" = "DEFAULT_GROUP" ] && [ "${RACERPC_NACOS_ALLOW_DEFAULT_GROUP:-0}" != "1" ]; then
  fail "RACERPC_NACOS_GROUP must not be DEFAULT_GROUP; set RACERPC_NACOS_ALLOW_DEFAULT_GROUP=1 to override"
fi

if { [ -n "$USERNAME" ] && [ -z "$PASSWORD" ]; } || { [ -z "$USERNAME" ] && [ -n "$PASSWORD" ]; }; then
  fail "RACERPC_NACOS_USERNAME and RACERPC_NACOS_PASSWORD must be provided together"
fi

log "target: addr=$ADDR namespace=${NAMESPACE:-<public>} group=$GROUP cluster=$CLUSTER auth=$([ -n "$USERNAME" ] && echo on || echo off)"

# ---------- 1. Go runner ----------
log "building Go nacos runner"
mkdir -p racerpc-go/build
( cd racerpc-go && go build -tags nacos -o build/racerpc-nacos-smoke ./cmd/nacos-smoke )
[ -x racerpc-go/build/racerpc-nacos-smoke ] || fail "Go nacos runner not produced"

# ---------- 2. Python runner ----------
log "ensuring python venv + nacos-sdk-python<3"
if [ ! -x racerpc-python/.venv/bin/python ]; then
  python3 -m venv racerpc-python/.venv
fi
# 3.x 换成了 asyncio 风格的 v2 包，没有同步 NacosClient，适配器要求 <3。
if ! racerpc-python/.venv/bin/python -c 'from nacos import NacosClient; assert hasattr(NacosClient, "list_naming_instance")' >/dev/null 2>&1; then
  racerpc-python/.venv/bin/python -m pip install -q --upgrade pip >/dev/null 2>&1 || true
  racerpc-python/.venv/bin/python -m pip install -q "nacos-sdk-python<3" >/dev/null \
    || fail "failed to install nacos-sdk-python<3"
fi
racerpc-python/.venv/bin/python -c 'from nacos import NacosClient; assert hasattr(NacosClient, "list_naming_instance")' \
  || fail "nacos-sdk-python<3 with sync NacosClient is required"

# ---------- 3. 三端离线自检 ----------
log "static-check (go / python / node)"
RACERPC_NACOS_ADDR="$ADDR" RACERPC_NACOS_GROUP="$GROUP" RACERPC_NACOS_CLUSTER="$CLUSTER" \
  racerpc-go/build/racerpc-nacos-smoke static-check
RACERPC_NACOS_ADDR="$ADDR" RACERPC_NACOS_GROUP="$GROUP" RACERPC_NACOS_CLUSTER="$CLUSTER" \
  racerpc-python/.venv/bin/python racerpc-python/cmd/nacos_smoke.py static-check
RACERPC_NACOS_ADDR="$ADDR" RACERPC_NACOS_GROUP="$GROUP" RACERPC_NACOS_CLUSTER="$CLUSTER" \
  node racerpc-node/cmd/nacos-smoke.js static-check

# ---------- 4. Java 主导的跨语言验收 ----------
MVN=(mvn -B -pl racerpc-registry-nacos -am test
     -Dtest=NacosCrossLanguageIT
     -Dsurefire.failIfNoSpecifiedTests=false
     "-Drpc.project.root=$ROOT"
     "-Dracerpc.it.nacos.address=$ADDR"
     "-Dracerpc.it.nacos.namespace=$NAMESPACE"
     "-Dracerpc.it.nacos.group=$GROUP"
     "-Dracerpc.it.nacos.cluster=$CLUSTER"
     "-Dracerpc.it.nacos.requireAuth=$REQUIRE_AUTH")
if [ -n "$NAMESPACE2" ]; then
  MVN+=("-Dracerpc.it.nacos.namespace2=$NAMESPACE2")
fi
if [ -n "${MAVEN_SETTINGS:-}" ]; then
  MVN+=(-s "$MAVEN_SETTINGS")
fi

log "running NacosCrossLanguageIT against $ADDR"
"${MVN[@]}" || fail "NacosCrossLanguageIT failed; see racerpc-registry-nacos/target/surefire-reports"

# ---------- 5. 结果断言：确保真的执行了，而不是被 assume 跳过 ----------
REPORT="racerpc-registry-nacos/target/surefire-reports/com.meepio.middleware.rpc.registry.nacos.NacosCrossLanguageIT.txt"
[ -f "$REPORT" ] || fail "surefire report missing: $REPORT (did the test class run?)"

PARSED="$(sed -nE 's/^Tests run: ([0-9]+), Failures: ([0-9]+), Errors: ([0-9]+), Skipped: ([0-9]+).*/\1 \2 \3 \4/p' "$REPORT" | head -1)"
[ -n "$PARSED" ] || fail "cannot parse surefire summary in $REPORT"
read -r TOTAL FAILURES ERRORS SKIPPED <<<"$PARSED"

[ "$TOTAL" -ge 2 ] || fail "expected 2 Nacos acceptance tests, ran $TOTAL"
[ "$FAILURES" -eq 0 ] && [ "$ERRORS" -eq 0 ] || fail "Nacos acceptance reported failures=$FAILURES errors=$ERRORS"

if [ "$REQUIRE_AUTH" = "1" ]; then
  [ "$SKIPPED" -eq 0 ] || fail "RACERPC_NACOS_REQUIRE_AUTH=1 but $SKIPPED test(s) were skipped"
else
  [ "$SKIPPED" -le 1 ] || fail "unexpected skips: $SKIPPED (are address/namespace reachable?)"
  [ "$SKIPPED" -eq 1 ] || fail "auth test should have been skipped without RACERPC_NACOS_REQUIRE_AUTH=1"
fi

log "verified on real Nacos: register / discover / deregister / restart / weight / transportType / metadata / group isolation"
if [ -n "$NAMESPACE2" ]; then
  log "verified: namespace isolation ($NAMESPACE vs $NAMESPACE2)"
fi
if [ "$REQUIRE_AUTH" = "1" ]; then
  log "verified: bad credentials rejected"
fi
log "DONE"
