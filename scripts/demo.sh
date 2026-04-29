#!/usr/bin/env bash
# demo.sh — Nexus-Ops 完整功能演示脚本
# 演示: 顺序/并行/钻石 DAG 工作流执行、实时事件流、错误处理
#
# 使用方法:
#   ./scripts/demo.sh                      # auto-start + demo
#   ./scripts/demo.sh --grpc :50051        # 连接已运行服务器
#   ./scripts/demo.sh --help               # 详细帮助

set -euo pipefail

# ── 默认值 ──────────────────────────────────────────────
GRPC_ADDR=""
HEALTH_PORT=""
AUTO_START=true
GRPC_PORT=25051
WS_PORT=28080
HPORT=28086
CLI="./bin/nexus-cli"
SERVER_BIN="./bin/nexus-server"
TIMEOUT_CLI=10

usage() {
  cat <<'EOF'
Usage: ./scripts/demo.sh [OPTIONS]

  不加参数: 自动启动服务器 (端口 25051/28080/28086)，运行演示，停止服务器，清理
  已运行服务器: 指定 --grpc 地址和 --health-port 即可

Options:
  --grpc HOST:PORT     连接已运行的 gRPC 服务器 (e.g. localhost:50051)
  --health PORT        健康检查端口 (e.g. 8086)，用于 /healthz /readyz
  --no-auto-start      不自动启动/停止服务器，仅运行演示

Examples:
  ./scripts/demo.sh                              # auto everything
  ./scripts/demo.sh --grpc :50051 --health 8086  # connect existing server
EOF
  exit 0
}

# ── 参数解析 ────────────────────────────────────────────
while [[ $# -gt 0 ]]; do
  case "$1" in
    --grpc)      GRPC_ADDR="$2"; AUTO_START=false; shift 2 ;;
    --health)    HEALTH_PORT="$2"; AUTO_START=false; shift 2 ;;
    --no-auto-start) AUTO_START=false; shift ;;
    --help|-h)   usage ;;
    *)           echo "Unknown flag: $1"; usage ;;
  esac
done

if $AUTO_START; then
  GRPC_ADDR="localhost:$GRPC_PORT"
  HEALTH_PORT="$HPORT"
fi
: "${GRPC_ADDR:?GRPC_ADDR not set}"
: "${HEALTH_PORT:?HEALTH_PORT not set}"

# ── 颜色 ────────────────────────────────────────────────
BOLD="\033[1m"; GREEN="\033[32m"; BLUE="\033[34m"
YELLOW="\033[33m"; RED="\033[31m"; RESET="\033[0m"

section() { echo -e "\n${BOLD}${BLUE}=== $1 ===${RESET}"; }
step()   { echo -e "${GREEN}  → $1${RESET}"; }
info()   { echo -e "${YELLOW}  ℹ $1${RESET}"; }
err()    { echo -e "${RED}  ✗ $1${RESET}"; }

# ── TMP ──────────────────────────────────────────────────
TMPDIR="$(mktemp -d /tmp/nexus-demo-XXXX)"
trap 'rm -rf "$TMPDIR"; cleanup_server' EXIT

# ── 提取 workflow ID ────────────────────────────────────
# CLI 输出行示例:   ID: wf-1777435828903208437
extract_id() {
  awk '/ID: wf-/ {print $2}' "$1" 2>/dev/null || true
}

# ── CLI 调用 (带超时保护) ───────────────────────────────
cli_submit() {
  timeout "$TIMEOUT_CLI" "$CLI" --no-color --server "$GRPC_ADDR" workflow submit "$1" >"$2" 2>&1 || {
    err "提交失败 — 服务器 $GRPC_ADDR 可达?"
    cat "$2" >&2
    exit 1
  }
}

cli_status() {
  timeout "$TIMEOUT_CLI" "$CLI" --no-color --server "$GRPC_ADDR" workflow status "$1" 2>&1 || true
}

cli_list() {
  timeout "$TIMEOUT_CLI" "$CLI" --no-color --server "$GRPC_ADDR" workflow list --limit 10 2>&1 || true
}

cli_stream() {
  timeout "$TIMEOUT_CLI" "$CLI" --no-color --server "$GRPC_ADDR" workflow stream "$1" 2>&1 || true
}

# ── 服务器自动管理 ──────────────────────────────────────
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
    sleep 0.2
    ((i++))
  done
  return 1
}

start_server() {
  if curl -sf "http://localhost:$HEALTH_PORT/healthz" >/dev/null 2>&1; then
    info "服务器已运行 (端口 $GRPC_ADDR / health :$HEALTH_PORT)"
    return 0
  fi

  step "启动 Nexus-Ops 服务器..."
  cat > "$TMPDIR/config.yaml" <<YAML
server:
  grpc_port: $GRPC_PORT
  ws_port: $WS_PORT
  health_port: $HPORT
  log_level: "info"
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
    info "服务器已就绪 (PID=$SERVER_PID, gRPC=:$GRPC_PORT, health=:$HPORT)"
  else
    err "服务器启动超时 — 检查 $TMPDIR/server.log"
    cat "$TMPDIR/server.log" >&2
    exit 1
  fi
}

# ══════════════════════════════════════════════════════════
# 演示开始
# ══════════════════════════════════════════════════════════

echo -e "${BOLD}Nexus-Ops 功能演示${RESET}"
echo -e "gRPC: $GRPC_ADDR  |  Health: :$HEALTH_PORT  |  自动启动: $AUTO_START"

if $AUTO_START; then
  start_server
fi

# ── 1. 基础 ─────────────────────────────────────────────
section "1. 基础: 单任务工作流 (Hello World)"

cat > "$TMPDIR/hello.yaml" <<'YAML'
name: hello-world
tasks:
  - id: greet
    script: "echo 'Nexus-Ops engine is alive'"
YAML

OUT="$TMPDIR/submit_hello.out"
step "提交工作流..."
cli_submit "$TMPDIR/hello.yaml" "$OUT"
WF_ID=$(extract_id "$OUT")
info "workflow_id = $WF_ID"

sleep 1
step "查询状态..."
cli_status "$WF_ID"

# ── 2. 串行 DAG ─────────────────────────────────────────
section "2. 串行 DAG: 三步流水线 (A → B → C)"

cat > "$TMPDIR/pipeline.yaml" <<'YAML'
name: serial-pipeline
tasks:
  - id: step-a
    script: "echo 'A: init' && sleep 0.2"
  - id: step-b
    script: "echo 'B: process' && sleep 0.2"
    depends_on: [step-a]
  - id: step-c
    script: "echo 'C: finalize' && sleep 0.2"
    depends_on: [step-b]
YAML

OUT="$TMPDIR/submit_pipeline.out"
step "提交串行流水线..."
cli_submit "$TMPDIR/pipeline.yaml" "$OUT"
WF_ID=$(extract_id "$OUT")

step "实时流式事件 (gRPC stream)..."
cli_stream "$WF_ID"

# ── 3. 并行扇出 ─────────────────────────────────────────
section "3. 并行扇出: 4 个独立任务同时执行"

cat > "$TMPDIR/parallel.yaml" <<'YAML'
name: parallel-fanout
tasks:
  - id: p1
    script: "echo 'parallel-1' && sleep 0.3"
  - id: p2
    script: "echo 'parallel-2' && sleep 0.3"
  - id: p3
    script: "echo 'parallel-3' && sleep 0.3"
  - id: p4
    script: "echo 'parallel-4' && sleep 0.3"
YAML

OUT="$TMPDIR/submit_parallel.out"
step "提交并行扇出 (预期~0.3s 完成, 不是 1.2s)..."
T0=$(date +%s%N)
cli_submit "$TMPDIR/parallel.yaml" "$OUT"
WF_ID=$(extract_id "$OUT")

sleep 2
cli_status "$WF_ID"
T1=$(date +%s%N)
ELAPSED_MS=$(( (T1 - T0) / 1000000 ))
info "总耗时 (含 2s 等待): ~${ELAPSED_MS}ms"

# ── 4. 钻石 DAG ─────────────────────────────────────────
section "4. 钻石 DAG: A → (B,C) → D"

cat > "$TMPDIR/diamond.yaml" <<'YAML'
name: diamond-dag
tasks:
  - id: root
    script: "echo 'root' && sleep 0.1"
  - id: left
    script: "echo 'left' && sleep 0.3"
    depends_on: [root]
  - id: right
    script: "echo 'right' && sleep 0.3"
    depends_on: [root]
  - id: sink
    script: "echo 'sink: all done' && sleep 0.1"
    depends_on: [left, right]
YAML

OUT="$TMPDIR/submit_diamond.out"
step "提交钻石 DAG (root → left+right 并行 → sink)..."
cli_submit "$TMPDIR/diamond.yaml" "$OUT"
WF_ID=$(extract_id "$OUT")

step "流式事件..."
cli_stream "$WF_ID"

step "最终状态..."
cli_status "$WF_ID"

# ── 5. 错误处理 ─────────────────────────────────────────
section "5. 错误处理: 脚本非零退出码"

cat > "$TMPDIR/fail.yaml" <<'YAML'
name: error-handling
tasks:
  - id: good
    script: "echo 'this works'"
  - id: bad
    script: "echo 'this fails' && exit 42"
    depends_on: [good]
  - id: skipped
    script: "echo 'never runs'"
    depends_on: [bad]
YAML

OUT="$TMPDIR/submit_fail.out"
step "提交含失败任务的工作流..."
cli_submit "$TMPDIR/fail.yaml" "$OUT"
WF_ID=$(extract_id "$OUT")
sleep 2

step "检查状态 (预期 FAILED, skipped 未执行)..."
cli_status "$WF_ID"

# ── 6. 工作流列表 ───────────────────────────────────────
section "6. 工作流列表 (展示历史记录)"
step "最近 10 个工作流..."
cli_list

# ── 7. 健康检查 ─────────────────────────────────────────
section "7. 健康检查端点"
info "/healthz → $(curl -sf http://localhost:$HEALTH_PORT/healthz 2>/dev/null || echo 'unreachable')"
info "/readyz  → $(curl -sf http://localhost:$HEALTH_PORT/readyz  2>/dev/null || echo 'unreachable')"

# ══════════════════════════════════════════════════════════
echo -e "\n${BOLD}${GREEN}=== 演示完成 ===${RESET}"
if [[ -n "$SERVER_PID" ]]; then
  info "停止服务器 (PID=$SERVER_PID)..."
  cleanup_server
fi
echo "临时文件: $TMPDIR (已自动清理)"
