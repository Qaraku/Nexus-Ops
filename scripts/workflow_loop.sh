#!/usr/bin/env bash
set -euo pipefail

# workflow_loop.sh
# Loop submit -> status -> list for a configurable duration.
#
# Usage:
#   scripts/workflow_loop.sh \
#     --server 127.0.0.1:50061 \
#     --duration-sec 120 \
#     --interval-sec 5 \
#     --list-limit 5 \
#     --workflow-file tmp/acceptance-workflow-20260412.yaml
#
# If --workflow-file is omitted, a temporary built-in workflow will be used.

CLI_BIN="${CLI_BIN:-./bin/nexus-cli}"
SERVER_ADDR="${SERVER_ADDR:-127.0.0.1:15051}"
DURATION_SEC="${DURATION_SEC:-120}"
INTERVAL_SEC="${INTERVAL_SEC:-5}"
LIST_LIMIT="${LIST_LIMIT:-5}"
WORKFLOW_FILE="${WORKFLOW_FILE:-}"
NO_COLOR_FLAG="--no-color"

TMP_WORKFLOW=""

usage() {
  cat <<'EOF'
Usage: scripts/workflow_loop.sh [options]

Options:
  --server <host:port>        gRPC server address (default: 127.0.0.1:15051)
  --duration-sec <seconds>    total run duration in seconds (default: 120)
  --interval-sec <seconds>    sleep between iterations (default: 5)
  --list-limit <n>            workflow list limit each iteration (default: 5)
  --workflow-file <path>      workflow YAML file path (optional)
  --help                      show this help

Environment overrides:
  CLI_BIN, SERVER_ADDR, DURATION_SEC, INTERVAL_SEC, LIST_LIMIT, WORKFLOW_FILE
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --server)
      SERVER_ADDR="$2"
      shift 2
      ;;
    --duration-sec)
      DURATION_SEC="$2"
      shift 2
      ;;
    --interval-sec)
      INTERVAL_SEC="$2"
      shift 2
      ;;
    --list-limit)
      LIST_LIMIT="$2"
      shift 2
      ;;
    --workflow-file)
      WORKFLOW_FILE="$2"
      shift 2
      ;;
    --help)
      usage
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      usage
      exit 2
      ;;
  esac
done

if ! [[ "$DURATION_SEC" =~ ^[0-9]+$ ]] || ! [[ "$INTERVAL_SEC" =~ ^[0-9]+$ ]] || ! [[ "$LIST_LIMIT" =~ ^[0-9]+$ ]]; then
  echo "duration/interval/list-limit must be integers" >&2
  exit 2
fi

if (( DURATION_SEC <= 0 || INTERVAL_SEC <= 0 || LIST_LIMIT <= 0 )); then
  echo "duration/interval/list-limit must be > 0" >&2
  exit 2
fi

if [[ ! -x "$CLI_BIN" ]]; then
  echo "cli binary not found or not executable: $CLI_BIN" >&2
  exit 2
fi

cleanup() {
  if [[ -n "$TMP_WORKFLOW" ]] && [[ -f "$TMP_WORKFLOW" ]]; then
    rm -f "$TMP_WORKFLOW"
  fi
}
trap cleanup EXIT

if [[ -z "$WORKFLOW_FILE" ]]; then
  TMP_WORKFLOW="$(mktemp /tmp/nexus-loop-workflow-XXXX.yaml)"
  cat >"$TMP_WORKFLOW" <<'YAML'
name: loop-workflow
tasks:
  - id: step-up
    type: shell
    payload:
      command: "uptime"
  - id: step-df
    type: shell
    payload:
      command: "df -h"
    depends_on: [step-up]
  - id: step-ps
    type: shell
    payload:
      command: "ps"
    depends_on: [step-df]
YAML
  WORKFLOW_FILE="$TMP_WORKFLOW"
fi

if [[ ! -f "$WORKFLOW_FILE" ]]; then
  echo "workflow file not found: $WORKFLOW_FILE" >&2
  exit 2
fi

echo "[loop] server=$SERVER_ADDR duration=${DURATION_SEC}s interval=${INTERVAL_SEC}s list_limit=$LIST_LIMIT"
echo "[loop] workflow_file=$WORKFLOW_FILE"

start_ts="$(date +%s)"
end_ts=$((start_ts + DURATION_SEC))
iteration=0
submitted=0
failed_submit=0

while :; do
  now="$(date +%s)"
  if (( now >= end_ts )); then
    break
  fi

  iteration=$((iteration + 1))
  echo
  echo "========== iteration $iteration ($(date '+%H:%M:%S')) =========="

  submit_out="$("$CLI_BIN" $NO_COLOR_FLAG --server "$SERVER_ADDR" workflow submit "$WORKFLOW_FILE" 2>&1 || true)"
  echo "$submit_out"

  wf_id="$(printf '%s\n' "$submit_out" | grep -Eo 'wf-[0-9]+' | head -n1 || true)"
  if [[ -n "$wf_id" ]]; then
    submitted=$((submitted + 1))

    echo "[status] $wf_id"
    "$CLI_BIN" $NO_COLOR_FLAG --server "$SERVER_ADDR" workflow status "$wf_id" || true

    echo "[list] limit=$LIST_LIMIT"
    "$CLI_BIN" $NO_COLOR_FLAG --server "$SERVER_ADDR" workflow list --limit "$LIST_LIMIT" || true
  else
    failed_submit=$((failed_submit + 1))
    echo "[warn] submit did not return workflow id"
  fi

  now="$(date +%s)"
  remaining=$((end_ts - now))
  if (( remaining <= 0 )); then
    break
  fi

  sleep_for=$INTERVAL_SEC
  if (( sleep_for > remaining )); then
    sleep_for=$remaining
  fi
  sleep "$sleep_for"
done

echo
echo "========== summary =========="
echo "iterations:      $iteration"
echo "submitted ok:    $submitted"
echo "submit failures: $failed_submit"
echo "duration(sec):   $DURATION_SEC"
