#!/usr/bin/env bash
# bench.sh — Nexus-Ops 压测脚本
# 测试: 并发吞吐量、延迟分布、系统资源占用
#
# 使用方法:
#   scripts/bench.sh              # 默认 15051 端口
#   scripts/bench.sh localhost:50051  # 指定 gRPC 地址
#
# 前提: bin/nexus-server 已编译且运行中
set -euo pipefail

SERVER="${1:-localhost:15051}"
CLI="./bin/nexus-cli"
NO_COLOR="--no-color"
CONCURRENT="${2:-20}"          # 并发工作流数
ITERATIONS="${3:-3}"           # 迭代轮次
TMPDIR="$(mktemp -d /tmp/nexus-bench-XXXX)"
trap 'rm -rf "$TMPDIR"' EXIT

BOLD="\033[1m"; GREEN="\033[32m"; CYAN="\033[36m"; RESET="\033[0m"
section() { echo -e "\n${BOLD}${CYAN}=== $1 ===${RESET}"; }
step()   { echo -e "${GREEN}  → $1${RESET}"; }

# 生成轻量级 benchmark workflow
cat > "$TMPDIR/bench.yaml" <<'YAML'
name: bench-task
tasks:
  - id: bench
    script: "uptime"
YAML

# 生成并行 fanout workflow (4 任务)
cat > "$TMPDIR/bench-fanout.yaml" <<'YAML'
name: bench-fanout
tasks:
  - id: a
    script: "uptime"
  - id: b
    script: "uptime"
  - id: c
    script: "uptime"
  - id: d
    script: "uptime"
YAML

# 生成钻石 DAG workflow
cat > "$TMPDIR/bench-diamond.yaml" <<'YAML'
name: bench-diamond
tasks:
  - id: root
    script: "uptime"
  - id: left
    script: "uptime"
    depends_on: [root]
  - id: right
    script: "uptime"
    depends_on: [root]
  - id: sink
    script: "uptime"
    depends_on: [left, right]
YAML

# ============================================================
section "压测 1: 单任务并发提交吞吐量"
# ============================================================
step "并发数=$CONCURRENT, 轮次=${ITERATIONS}"

for round in $(seq 1 $ITERATIONS); do
  echo "  --- Round $round/$ITERATIONS ---"
  
  T0=$(date +%s%N)
  PIDS=()
  # 并发提交
  for i in $(seq 1 $CONCURRENT); do
    $CLI $NO_COLOR --server "$SERVER" workflow submit "$TMPDIR/bench.yaml" >/dev/null 2>&1 &
    PIDS+=($!)
  done
  for pid in "${PIDS[@]}"; do wait "$pid"; done
  T1=$(date +%s%N)
  
  LATENCY_MS=$(( (T1 - T0) / 1000000 ))
  THROUGHPUT=$(echo "scale=1; $CONCURRENT * 1000 / $LATENCY_MS" | bc 2>/dev/null || echo "N/A")
  echo "    提交 ${CONCURRENT} 个工作流: ${LATENCY_MS}ms (${THROUGHPUT} wf/s)"
done

# ============================================================
section "压测 2: 并行扇出 DAG 延迟分布"
# ============================================================
SAMPLE_COUNT=10
declare -a TIMES

step "采样 $SAMPLE_COUNT 次并行扇出执行 (每个 4 任务)..."
for i in $(seq 1 $SAMPLE_COUNT); do
  T0=$(date +%s%N)
  WF_ID=$($CLI $NO_COLOR --server "$SERVER" workflow submit "$TMPDIR/bench-fanout.yaml" 2>/dev/null | grep -oP 'wf-\d+')
  
  # 轮询等待完成
  for _ in $(seq 1 50); do
    STATUS=$($CLI $NO_COLOR --server "$SERVER" workflow status "$WF_ID" 2>/dev/null | grep -oP 'COMPLETED|FAILED' || echo "")
    [[ "$STATUS" == "COMPLETED" ]] && break
    sleep 0.05
  done
  T1=$(date +%s%N)
  TIMES[$i]=$(( (T1 - T0) / 1000000 ))
  printf "    [%2d] %4dms\n" "$i" "${TIMES[$i]}"
done

# 统计
SORTED=($(printf '%s\n' "${TIMES[@]}" | sort -n))
MIN=${SORTED[1]}
MAX=${SORTED[$SAMPLE_COUNT]}
P50=${SORTED[$((SAMPLE_COUNT / 2))]}
P95=${SORTED[$((SAMPLE_COUNT * 95 / 100))]}
P99=${SORTED[$((SAMPLE_COUNT * 99 / 100))]}

echo ""
echo "  ┌──────────────┬────────┐"
printf "  │ %-12s │ %6s │\n" "指标" "时间(ms)"
echo "  ├──────────────┼────────┤"
printf "  │ %-12s │ %6s │\n" "min" "$MIN"
printf "  │ %-12s │ %6s │\n" "p50 (中位数)" "$P50"
printf "  │ %-12s │ %6s │\n" "p95" "$P95"
printf "  │ %-12s │ %6s │\n" "p99" "$P99"
printf "  │ %-12s │ %6s │\n" "max" "$MAX"
echo "  └──────────────┴────────┘"

# ============================================================
section "压测 3: 钻石 DAG 调度开销"
# ============================================================
step "采样 $SAMPLE_COUNT 次钻石 DAG (4 节点, 3 层)..."
declare -a DTIMES
for i in $(seq 1 $SAMPLE_COUNT); do
  T0=$(date +%s%N)
  WF_ID=$($CLI $NO_COLOR --server "$SERVER" workflow submit "$TMPDIR/bench-diamond.yaml" 2>/dev/null | grep -oP 'wf-\d+')
  for _ in $(seq 1 50); do
    STATUS=$($CLI $NO_COLOR --server "$SERVER" workflow status "$WF_ID" 2>/dev/null | grep -oP 'COMPLETED|FAILED' || echo "")
    [[ "$STATUS" == "COMPLETED" ]] && break
    sleep 0.05
  done
  T1=$(date +%s%N)
  DTIMES[$i]=$(( (T1 - T0) / 1000000 ))
done

DSORTED=($(printf '%s\n' "${DTIMES[@]}" | sort -n))
D_MIN=${DSORTED[1]}
D_P50=${DSORTED[$((SAMPLE_COUNT / 2))]}
D_P95=${DSORTED[$((SAMPLE_COUNT * 95 / 100))]}
D_MAX=${DSORTED[$SAMPLE_COUNT]}

echo "  钻石 DAG 执行延迟: min=${D_MIN}ms, p50=${D_P50}ms, p95=${D_P95}ms, max=${D_MAX}ms"

# ============================================================
section "压测 4: 内存与系统资源 (需在服务器侧观测)"
# ============================================================
SERVER_PID=$(pgrep -f 'nexus-server' | head -1 || echo "")
if [[ -n "$SERVER_PID" ]]; then
  step "服务器 PID: $SERVER_PID"
  info "RSS: $(awk '/VmRSS/ {print $2}' /proc/$SERVER_PID/status 2>/dev/null || echo 'N/A') kB"
  info "goroutines: $(ls /proc/$SERVER_PID/task 2>/dev/null | wc -l || echo 'N/A')"
fi

echo -e "\n${BOLD}${GREEN}=== 压测完成 ===${RESET}"
echo "性能摘要:"
echo "  - 并发 $CONCURRENT workflow 提交延迟: ~${LATENCY_MS}ms"
echo "  - 并行扇出 p50: ${P50}ms, p95: ${P95}ms"
echo "  - 钻石 DAG p50: ${D_P50}ms"
