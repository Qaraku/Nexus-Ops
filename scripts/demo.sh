#!/usr/bin/env bash
# demo.sh — Nexus-Ops 完整功能演示脚本
# 演示: 顺序/并行/钻石 DAG 工作流执行、实时事件流、错误处理
#
# 使用方法:
#   scripts/demo.sh              # 默认端口 15051
#   scripts/demo.sh localhost:50051  # 指定 gRPC 地址
#
# 前提: bin/nexus-server 已编译且运行中
set -euo pipefail

SERVER="${1:-localhost:15051}"
CLI="./bin/nexus-cli"
NO_COLOR="--no-color"
TMPDIR="$(mktemp -d /tmp/nexus-demo-XXXX)"
trap 'rm -rf "$TMPDIR"' EXIT

BOLD="\033[1m"
GREEN="\033[32m"
BLUE="\033[34m"
YELLOW="\033[33m"
RESET="\033[0m"

section() { echo -e "\n${BOLD}${BLUE}=== $1 ===${RESET}"; }
step()   { echo -e "${GREEN}  → $1${RESET}"; }
info()   { echo -e "${YELLOW}  ℹ $1${RESET}"; }

# ============================================================
section "1. 基础: 单任务工作流 (Hello World)"
# ============================================================
cat > "$TMPDIR/hello.yaml" <<'YAML'
name: hello-world
tasks:
  - id: greet
    script: "echo 'Nexus-Ops engine is alive'"
YAML

step "提交工作流..."
WF_ID=$($CLI $NO_COLOR --server "$SERVER" workflow submit "$TMPDIR/hello.yaml" 2>/dev/null | grep -oP 'wf-\d+')
info "workflow_id = $WF_ID"

sleep 1
step "查询状态..."
$CLI $NO_COLOR --server "$SERVER" workflow status "$WF_ID" 2>/dev/null

# ============================================================
section "2. 串行 DAG: 三步流水线 (A → B → C)"
# ============================================================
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

step "提交串行流水线..."
WF_ID=$($CLI $NO_COLOR --server "$SERVER" workflow submit "$TMPDIR/pipeline.yaml" 2>/dev/null | grep -oP 'wf-\d+')

step "实时流式事件 (gRPC stream)..."
timeout 5 $CLI $NO_COLOR --server "$SERVER" workflow stream "$WF_ID" 2>/dev/null || true

# ============================================================
section "3. 并行扇出: 4 个独立任务同时执行"
# ============================================================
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

step "提交并行扇出 (预期~0.3s 完成, 不是 1.2s)..."
T0=$(date +%s%N)
WF_ID=$($CLI $NO_COLOR --server "$SERVER" workflow submit "$TMPDIR/parallel.yaml" 2>/dev/null | grep -oP 'wf-\d+')

sleep 2
$CLI $NO_COLOR --server "$SERVER" workflow status "$WF_ID" 2>/dev/null
T1=$(date +%s%N)
ELAPSED_MS=$(( (T1 - T0) / 1000000 ))
info "总耗时 (含 2s 等待): ~${ELAPSED_MS}ms"

# ============================================================
section "4. 钻石 DAG: A → (B,C) → D"
# ============================================================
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

step "提交钻石 DAG (root → left+right 并行 → sink)..."
WF_ID=$($CLI $NO_COLOR --server "$SERVER" workflow submit "$TMPDIR/diamond.yaml" 2>/dev/null | grep -oP 'wf-\d+')

step "流式事件..."
timeout 5 $CLI $NO_COLOR --server "$SERVER" workflow stream "$WF_ID" 2>/dev/null || true

step "最终状态..."
$CLI $NO_COLOR --server "$SERVER" workflow status "$WF_ID" 2>/dev/null

# ============================================================
section "5. 错误处理: 脚本非零退出码"
# ============================================================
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

step "提交含失败任务的工作流..."
WF_ID=$($CLI $NO_COLOR --server "$SERVER" workflow submit "$TMPDIR/fail.yaml" 2>/dev/null | grep -oP 'wf-\d+')
sleep 2

step "检查状态 (预期 FAILED, skipped 未执行)..."
$CLI $NO_COLOR --server "$SERVER" workflow status "$WF_ID" 2>/dev/null

# ============================================================
section "6. 工作流列表 (展示历史记录)"
# ============================================================
step "最近 10 个工作流..."
$CLI $NO_COLOR --server "$SERVER" workflow list --limit 10 2>/dev/null

# ============================================================
section "7. 健康检查端点"
# ============================================================
HEALTH_PORT="${2:-8086}"
info "/healthz → $(curl -s http://localhost:$HEALTH_PORT/healthz 2>/dev/null || echo 'unreachable')"
info "/readyz → $(curl -s http://localhost:$HEALTH_PORT/readyz 2>/dev/null || echo 'unreachable')"

# ============================================================
echo -e "\n${BOLD}${GREEN}=== 演示完成 ===${RESET}"
echo "临时文件: $TMPDIR (已自动清理)"
