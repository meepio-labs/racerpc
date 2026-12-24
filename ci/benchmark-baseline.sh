#!/usr/bin/env bash
# ci/benchmark-baseline.sh — 四语言 unary 压测基线采集
#
# 在目标机型上按固定参数跑进程内 unary 压测，产出可直接对照告警阈值的基线。
# 默认跑 go、node、python；Java 需显式 --langs all 或 --langs java，
# 因为 Maven 构建较慢，且低核数容器容易触发 native thread 不足。
#
# 用法：
#   bash ci/benchmark-baseline.sh
#   bash ci/benchmark-baseline.sh --langs go,node --duration 10 --concurrency 64
#   bash ci/benchmark-baseline.sh --langs all --out build/benchmark/prod-a
#
# 输出：
#   <out>/result.jsonl   每行一个语言的压测结果
#   <out>/meta.json      机型、核数、参数、git 提交
#   <out>/summary.md     markdown 表格
#
# Python 端需要 protobuf，PYTHON_BIN 可指定解释器，默认 python3。
# 任一端报错（err > 0）或压测失败，脚本以非 0 退出，避免把噪声当基线。

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

LANGS="go,node,python"
DURATION="5"
CONCURRENCY="32"
MESSAGE="hi"
OUT_DIR=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --langs) LANGS="$2"; shift 2 ;;
    --duration) DURATION="$2"; shift 2 ;;
    --concurrency) CONCURRENCY="$2"; shift 2 ;;
    --message) MESSAGE="$2"; shift 2 ;;
    --out) OUT_DIR="$2"; shift 2 ;;
    -h|--help) sed -n '2,22p' "${BASH_SOURCE[0]}"; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

if [[ "$LANGS" == "all" ]]; then
  LANGS="go,node,python,java"
fi

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_DIR="${OUT_DIR:-$ROOT/build/benchmark/$STAMP}"
mkdir -p "$OUT_DIR"
RESULT="$OUT_DIR/result.jsonl"
: > "$RESULT"

CPU_COUNT="$( (sysctl -n hw.ncpu 2>/dev/null || nproc 2>/dev/null || echo 0) )"

# 压测工具输出的字段顺序固定，这里按字段名取整数值，避免依赖 jq。
# Python 端 json.dumps 默认在冒号后加空格，因此匹配时允许空白。
json_field() {
  sed -n "s/.*\"$2\": *\([0-9][0-9]*\).*/\1/p" <<< "$1"
}

FAILED=0
declare -a ROWS=()

accept_result() {
  local lang="$1" json="$2"
  case "$json" in
    \{*) ;;
    *) echo "[bench] $lang 没有输出 JSON：$json" >&2; FAILED=1; return ;;
  esac
  local err
  err="$(json_field "$json" err)"
  printf '%s\n' "$json" >> "$RESULT"
  ROWS+=("$lang	$(json_field "$json" qps)	$(json_field "$json" p50_us)	$(json_field "$json" p99_us)	${err:-?}")
  if [[ "${err:-1}" != "0" ]]; then
    echo "[bench] $lang 报告 err=$err，本次结果不能作为基线" >&2
    FAILED=1
  fi
}

run_go() {
  echo "[bench] go …" >&2
  (cd racerpc-go && go build -o build/racerpc-benchmark ./cmd/benchmark)
  local out
  out="$(racerpc-go/build/racerpc-benchmark -duration="${DURATION}s" \
    -concurrency="$CONCURRENCY" -message "$MESSAGE" | tail -n 1)"
  accept_result go "$out"
}

run_node() {
  echo "[bench] node …" >&2
  if [[ ! -d racerpc-node/node_modules/protobufjs ]]; then
    (cd racerpc-node && npm ci --silent)
  fi
  local out
  out="$(node racerpc-node/cmd/benchmark.js --duration="$DURATION" \
    --concurrency="$CONCURRENCY" --message="$MESSAGE" | tail -n 1)"
  accept_result node "$out"
}

run_python() {
  echo "[bench] python …" >&2
  local py="${PYTHON_BIN:-python3}"
  if ! "$py" -c 'import google.protobuf' >/dev/null 2>&1; then
    echo "[bench] $py 缺少 protobuf，先建虚拟环境并 pip install protobuf，或用 PYTHON_BIN 指定解释器" >&2
    FAILED=1
    return
  fi
  local out
  out="$("$py" racerpc-python/cmd/benchmark.py --duration "$DURATION" \
    --concurrency "$CONCURRENCY" --message "$MESSAGE" | tail -n 1)"
  accept_result python "$out"
}

run_java() {
  echo "[bench] java …（Maven 构建，首次较慢）" >&2
  local log="$OUT_DIR/java-mvn.log"
  local mvn_args
  mvn_args=()
  # 公司内网通常要指定 mirror 配置，本地无外网时同样复用该文件。
  if [[ -n "${MAVEN_SETTINGS:-}" ]]; then
    mvn_args+=("-s" "$MAVEN_SETTINGS")
  fi
  if ! mvn -o -q ${mvn_args[@]+"${mvn_args[@]}"} -pl racerpc-example -am test -Dtest=JavaBenchmarkTest \
      -Dsurefire.failIfNoSpecifiedTests=false \
      -Dbenchmark.duration="$DURATION" \
      -Dbenchmark.concurrency="$CONCURRENCY" \
      -Dbenchmark.message="$MESSAGE" > "$log" 2>&1; then
    echo "[bench] java 压测失败，日志见 $log" >&2
    FAILED=1
    return
  fi
  local out
  out="$(sed -n 's/^BENCH //p' "$log" | tail -n 1)"
  accept_result java "$out"
}

run_lang() {
  case "$1" in
    go) run_go ;;
    node) run_node ;;
    python) run_python ;;
    java) run_java ;;
    *) echo "unknown language: $1" >&2; exit 2 ;;
  esac
}

IFS=',' read -r -a SELECTED <<< "$LANGS"
for lang in "${SELECTED[@]}"; do
  if [[ -z "$lang" ]]; then
    continue
  fi
  run_lang "$lang"
done

{
  printf '{\n'
  printf '  "stamp": "%s",\n' "$STAMP"
  printf '  "host": "%s",\n' "$(hostname)"
  printf '  "platform": "%s",\n' "$(uname -sr)"
  printf '  "machine": "%s",\n' "$(uname -m)"
  printf '  "cpu_count": %s,\n' "${CPU_COUNT:-0}"
  printf '  "duration_s": %s,\n' "$DURATION"
  printf '  "concurrency": %s,\n' "$CONCURRENCY"
  printf '  "message": "%s",\n' "$MESSAGE"
  printf '  "git": "%s"\n' "$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
  printf '}\n'
} > "$OUT_DIR/meta.json"

{
  echo "# RaceRPC 压测基线"
  echo
  echo "- 时间（UTC）：$STAMP"
  echo "- 机型：$(uname -sr) / $(uname -m) / ${CPU_COUNT:-0} 核"
  echo "- 参数：duration=${DURATION}s concurrency=${CONCURRENCY} message=\"$MESSAGE\""
  echo
  echo "| 语言 | QPS | p50 (µs) | p99 (µs) | 错误 |"
  echo "| --- | --- | --- | --- | --- |"
  if [[ ${#ROWS[@]} -gt 0 ]]; then
    for row in "${ROWS[@]}"; do
      IFS=$'\t' read -r lang qps p50 p99 err <<< "$row"
      echo "| $lang | $qps | $p50 | $p99 | $err |"
    done
  fi
  echo
  echo "明细见 result.jsonl，机型与参数见 meta.json。"
} > "$OUT_DIR/summary.md"

cat "$OUT_DIR/summary.md"
echo
echo "结果目录：$OUT_DIR"

if [[ "$FAILED" != "0" ]]; then
  exit 1
fi
