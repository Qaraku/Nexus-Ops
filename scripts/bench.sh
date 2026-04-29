#!/usr/bin/env bash
# bench.sh — Nexus-Ops 压测脚本
# 测试: 并发吞吐量、延迟分布、系统资源占用
#
# 使用方法:
#   ./scripts/bench.sh                      # auto-start + bench
#   ./scripts/bench.sh --grpc :50051        # 连接已运行服务器

set -euo pipefail

GRPC_ADDR=""
AUTO_START=true
GRPC_PORT=25051
HPORT=28086
WS_PORT=28080
CLI="./bin/nexus-cli"
SERVER_BIN="./bin/nexus-server"
TIMEOUT_CLI=10
CONCURRENT="${2:-20}"
ITERATIONS="${3:-3}"

usage() {
  cat <<'EOF'
Usage: ./scripts/bench.sh [OPTIONS] [CONCURRENT] [ITERATIONS]

  不加参数: 自动启动服务器 (端口 25051/28086)，运行压测，停止服务器
  已运行服务器: 指定 --grpc 地址

Options:
  --grpc HOST:PORT     连接已运行的 gRPC 服务器
  --no-auto-start      不自动启动/停止服务器

Examples:
  ./scripts/bench.sh                           # auto everything
  ./scripts/bench.sh --grpc :50051 30 5        # connect existing, 30 concurrency, 5 rounds
EOF
  exit 0
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --grpc)      GRPC_ADDR="$2"; AUTO_START=false; shift 2 ;;
    --health)    shift 2 ;;  # bench doesn't need health separately, ignore
    --no-auto-start) AUTO_START=false; shift ;;
    --help|-h)   usage ;;
    *)           CONCURRENT="$1"; shift
                 if [[ $# -gt 0 && "$1" =~ ^[0-9]+$ ]]; then ITERATIONS="$1"; shift; fi ;;
  esac
done

if $AUTO_START; then
  GRPC_ADDR="localhost:$GRPC_PORT"
fi
: "${GRPC_ADDR:?GRPC_ADDR not set}"

BOLD="\033[1m"; GREEN="\033[32m"; CYAN="\033[36m"; YELLOW="\033[33m"; RED="\033[31m"; RESET="\033[0m"
section() { echo -e "\n${BOLD}${CYAN}=== $1 ===${RESET}"; }
step()   { echo -e "${GREEN}  → $1${RESET}"; }
info()   { echo -e "${YELLOW}  ℹ $1${RESET}"; }
err()    { echo -e "${RED}  ✗ $1${RESET}"; }

TMPDIR="$(mktemp -d /tmp/nexus-bench-XXXX)"
trap 'rm -rf "$TMPDIR"; cleanup_server' EXIT

extract_id() { awk '/ID: wf-/ {print $2}' "$1" 2>/dev/null || true; }

SERVER_PID=""
cleanup_server() {
  if [[ -n "$SERVER_PID" ]]; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
}

wait_health() {
  local port="$1" max=30 i=0
  while [[ $i -lt $max ]]; do
    if curl -sf "http://localhost:$port/healthz" >/dev/null 2>&1; then return 0; fi
    sleep 0.2; ((i++))
  done
  return 1
}

start_server() {
  if curl -sf "http://localhost:$HPORT/healthz" >/dev/null 2>&1; then
    info "服务器已运行 (端口 $GRPC_ADDR)"
    return 0
  fi
  step "启动 Nexus-Ops 服务器..."
  cat > "$TMPDIR/config.yaml" <<YAML
server:
  grpc_port: $GRPC_PORT
  ws_port: $WS_PORT
  health_port: $HPORT
  log_level: "warn"
orchestrator:
  max_concurrent_tasks: 10
  workflow_timeout: "5m"
  task_timeout: "5m"
  scheduler_buffer_size: 100
webhook:
  enabled: false
rate_limit:
  rate: 100
  burst: 200
circuit_breaker:
  max_failures: 5
  timeout: "30s"
YAML
  "$SERVER_BIN" --config "$TMPDIR/config.yaml" >"$TMPDIR/server.log" 2>&1 &
  SERVER_PID=$!
  step "等待服务器就绪..."
  if wait_health "$HPORT"; then
    info "服务器已就绪 (PID=$SERVER_PID)"
  else
    err "服务器启动超时"; cat "$TMPDIR/server.log" >&2; exit 1
  fi
}

echo -e "${BOLD}Nexus-Ops 压测${RESET}"
echo -e "gRPC: $GRPC_ADDR  |  并发: $CONCURRENT  |  轮次: $ITERATIONS"

if $AUTO_START; then
  start_server
fi

cat > "$TMPDIR/bench.yaml" <<'YAML'
name: bench-task
tasks:
  - id: bench
    script: "uptime"
YAML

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

section "压测 1: 单任务并发提交吞吐量"
step "并发数=$CONCURRENT, 轮次=${ITERATIONS}"

for round in $(seq 1 $ITERATIONS); do
  echo "  --- Round $round/$ITERATIONS ---"
  T0=$(date +%s%N)
  PIDS=()
  for i in $(seq 1 $CONCURRENT); do
    timeout "$TIMEOUT_CLI" "$CLI" --no-color --server "$GRPC_ADDR" workflow submit "$TMPDIR/bench.yaml" >/dev/null 2>&1 &
    PIDS+=($!)
  done
  for pid in "${PIDS[@]}"; do wait "$pid" 2>/dev/null || true; done
  T1=$(date +%s%N)
  LATENCY_MS=$(( (T1 - T0) / 1000000 ))
  THROUGHPUT=$(echo "scale=1; $CONCURRENT * 1000 / $LATENCY_MS" | bc 2>/dev/null || echo "N/A")
  echo "    提交 ${CONCURRENT} 个工作流: ${LATENCY_MS}ms (${THROUGHPUT} wf/s)"
done

section "压测 2: 并行扇出 DAG 延迟分布"
SAMPLE_COUNT=10

step "采样 $SAMPLE_COUNT 次并行扇出执行 (每个 4 任务)..."
declare -a TIMES
for i in $(seq 1 $SAMPLE_COUNT); do
  T0=$(date +%s%N)
  OUT="$TMPDIR/fanout_submit_$i.out"
  timeout "$TIMEOUT_CLI" "$CLI" --no-color --server "$GRPC_ADDR" workflow submit "$TMPDIR/bench-fanout.yaml" >"$OUT" 2>&1 || true
  WF_ID=$(extract_id "$OUT")
  if [[ -z "$WF_ID" ]]; then
    TIMES[$i]=0
    printf "    [%2d] FAILED\n" "$i"
    continue
  fi
  for _ in $(seq 1 50); do
    STATUS=$(timeout 5 "$CLI" --no-color --server "$GRPC_ADDR" workflow status "$WF_ID" 2>/dev/null | grep -o 'COMPLETED' || echo "")
    [[ "$STATUS" == "COMPLETED" ]] && break
    sleep 0.05
  done
  T1=$(date +%s%N)
  TIMES[$i]=$(( (T1 - T0) / 1000000 ))
  printf "    [%2d] %4dms\n" "$i" "${TIMES[$i]}"
done

SORTED=($(printf '%s\n' "${TIMES[@]}" | sort -n))
N=${#SORTED[@]}
MIN=${SORTED[0]}
MAX=${SORTED[$((N - 1))]}
P50=${SORTED[$((N / 2))]}
P95=${SORTED[$((N * 95 / 100))]}
P99=${SORTED[$((N * 99 / 100))]}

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

section "压测 3: 钻石 DAG 调度开销"
step "采样 $SAMPLE_COUNT 次钻石 DAG (4 节点, 3 层)..."
declare -a DTIMES
for i in $(seq 1 $SAMPLE_COUNT); do
  T0=$(date +%s%N)
  OUT="$TMPDIR/diamond_submit_$i.out"
  timeout "$TIMEOUT_CLI" "$CLI" --no-color --server "$GRPC_ADDR" workflow submit "$TMPDIR/bench-diamond.yaml" >"$OUT" 2>&1 || true
  WF_ID=$(extract_id "$OUT")
  if [[ -z "$WF_ID" ]]; then
    DTIMES[$i]=0; continue
  fi
  for _ in $(seq 1 50); do
    STATUS=$(timeout 5 "$CLI" --no-color --server "$GRPC_ADDR" workflow status "$WF_ID" 2>/dev/null | grep -o 'COMPLETED' || echo "")
    [[ "$STATUS" == "COMPLETED" ]] && break
    sleep 0.05
  done
  T1=$(date +%s%N)
  DTIMES[$i]=$(( (T1 - T0) / 1000000 ))
done

DSORTED=($(printf '%s\n' "${DTIMES[@]}" | sort -n))
DN=${#DSORTED[@]}
D_MIN=${DSORTED[0]}
D_P50=${DSORTED[$((DN / 2))]}
D_P95=${DSORTED[$((DN * 95 / 100))]}
D_MAX=${DSORTED[$((DN - 1))]}

echo "  钻石 DAG 执行延迟: min=${D_MIN}ms, p50=${D_P50}ms, p95=${D_P95}ms, max=${D_MAX}ms"

section "压测 4: 内存与系统资源"
SERVER_PID_OBS=$(pgrep -f 'nexus-server' | head -1 || echo "")
if [[ -n "$SERVER_PID_OBS" ]]; then
  step "服务器 PID: $SERVER_PID_OBS"
  info "RSS: $(awk '/VmRSS/ {print $2}' /proc/$SERVER_PID_OBS/status 2>/dev/null || echo 'N/A') kB"
  info "goroutines: $(ls /proc/$SERVER_PID_OBS/task 2>/dev/null | wc -l || echo 'N/A')"
fi

echo -e "\n${BOLD}${GREEN}=== 压测完成 ===${RESET}"
echo "性能摘要:"
echo "  - 并发 $CONCURRENT workflow 提交吞吐量: ${LATENCY_MS}ms"
echo "  - 并行扇出 p50: ${P50}ms, p95: ${P95}ms"
echo "  - 钻石 DAG p50: ${D_P50}ms"

if [[ -n "$SERVER_PID" ]]; then
  info "停止服务器 (PID=$SERVER_PID)..."
  cleanup_server
fi
