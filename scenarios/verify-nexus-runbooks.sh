#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd -- "$SCRIPT_DIR/.." && pwd)"
CLI_BIN="${CLI_BIN:-$ROOT_DIR/bin/nexus-cli}"
SERVER_ADDR="${SERVER_ADDR:-127.0.0.1:15151}"
EVIDENCE_DIR="${EVIDENCE_DIR:-$SCRIPT_DIR/.nexus-verification}"

cli() {
  "$CLI_BIN" --no-color --server "$SERVER_ADDR" "$@"
}

wait_for_cli() {
  local deadline=$((SECONDS + 60))
  while ((SECONDS < deadline)); do
    if cli workflow list --limit 1 >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  echo "Nexus-Ops gRPC endpoint did not become ready: $SERVER_ADDR" >&2
  return 1
}

wait_for_status() {
  local workflow_id="$1" expected="$2" output_file="$3"
  local deadline=$((SECONDS + 2700)) output=""
  while ((SECONDS < deadline)); do
    output="$(cli workflow status "$workflow_id" --raw 2>&1 || true)"
    printf '%s\n' "$output" > "$output_file"
    if grep -Eq "^  Status: .*${expected}( |$)" <<<"$output"; then
      printf '%s\n' "$output"
      return 0
    fi
    if grep -Eq '^  Status: .* (SUCCEEDED|FAILED|CANCELLED)( |$)' <<<"$output"; then
      printf '%s\n' "$output" >&2
      echo "workflow $workflow_id reached an unexpected terminal status; wanted $expected" >&2
      return 1
    fi
    sleep 2
  done
  printf '%s\n' "$output" >&2
  echo "workflow $workflow_id did not reach $expected before timeout" >&2
  return 1
}

run_workflow() {
  local label="$1" workflow_file="$2" task_id="$3" expected="$4"
  local dir="$EVIDENCE_DIR/$label"
  mkdir -p "$dir"

  local submit_output workflow_id status_output attempts attempt_id
  submit_output="$(cli workflow submit "$workflow_file")"
  printf '%s\n' "$submit_output" | tee "$dir/submit.txt"
  workflow_id="$(grep -Eo 'wf-[0-9]+' <<<"$submit_output" | head -n1)"
  [[ -n "$workflow_id" ]]
  printf '%s\n' "$workflow_id" > "$dir/workflow-id"

  wait_for_status "$workflow_id" "$expected" "$dir/status.txt"
  status_output="$(cat "$dir/status.txt")"
  grep -q "$expected" <<<"$status_output"

  attempts="$(cli workflow attempts "$workflow_id" "$task_id" --raw)"
  printf '%s\n' "$attempts" | tee "$dir/attempts.txt"
  [[ "$(grep -cE 'Attempt #[0-9]+' <<<"$attempts")" == 1 ]]
  grep -q "$expected" <<<"$attempts"

  attempt_id="$(grep -Eo 'att-[^[:space:]]+' <<<"$attempts" | head -n1)"
  [[ -n "$attempt_id" ]]
  printf '%s\n' "$attempt_id" > "$dir/attempt-id"
  cli workflow logs "$attempt_id" --limit 100 --forward > "$dir/logs-head.txt"
  cli workflow logs "$attempt_id" --limit 200 > "$dir/logs-tail.txt"

  LAST_WORKFLOW_ID="$workflow_id"
  LAST_ATTEMPT_ID="$attempt_id"
}

run_gitea() {
  run_workflow \
    gitea \
    "$ROOT_DIR/scenarios/gitea-upgrade/workflow.yaml" \
    gitea-upgrade-runbook \
    SUCCEEDED
  grep -Fq 'Gitea baseline passed:' "$EVIDENCE_DIR/gitea/logs-tail.txt"
  printf 'gitea workflow=%s attempt=%s status=SUCCEEDED\n' "$LAST_WORKFLOW_ID" "$LAST_ATTEMPT_ID" | tee -a "$EVIDENCE_DIR/summary.txt"
}

run_miniflux_control() {
  run_workflow \
    miniflux-control \
    "$ROOT_DIR/scenarios/miniflux-upgrade/workflow-control.yaml" \
    miniflux-upgrade-control \
    SUCCEEDED
  grep -Fq 'control environment passed:' "$EVIDENCE_DIR/miniflux-control/logs-tail.txt"
  printf 'miniflux-control workflow=%s attempt=%s status=SUCCEEDED\n' "$LAST_WORKFLOW_ID" "$LAST_ATTEMPT_ID" | tee -a "$EVIDENCE_DIR/summary.txt"
}

run_miniflux_failure() {
  run_workflow \
    miniflux-failure \
    "$ROOT_DIR/scenarios/miniflux-upgrade/workflow-failure.yaml" \
    miniflux-upgrade-failure \
    FAILED
  grep -Fq 'failure kind: EXIT_NON_ZERO' "$EVIDENCE_DIR/miniflux-failure/attempts.txt"
  grep -Fq 'exit code: 1' "$EVIDENCE_DIR/miniflux-failure/attempts.txt"
  grep -Fq '[Migration v119]' "$EVIDENCE_DIR/miniflux-failure/logs-tail.txt"
  grep -Fq 'must be owner of extension hstore' "$EVIDENCE_DIR/miniflux-failure/logs-tail.txt"
  grep -Fq 'propagating real Miniflux migration exit code: 1' "$EVIDENCE_DIR/miniflux-failure/logs-tail.txt"
  printf 'miniflux-failure workflow=%s attempt=%s status=FAILED real_exit=1\n' "$LAST_WORKFLOW_ID" "$LAST_ATTEMPT_ID" | tee -a "$EVIDENCE_DIR/summary.txt"
}

usage() {
  cat <<'EOF_USAGE'
Usage: scenarios/verify-nexus-runbooks.sh [all|gitea|miniflux-control|miniflux-failure]

The Nexus-Ops server must already be running with the host-local profile and
access to the Docker daemon. Its startup directory is irrelevant; this relative
command is only a repository-root shell example:
  ./bin/nexus-server -config scenarios/nexus-ops-config.yaml

Evidence is written to scenarios/.nexus-verification by default.
EOF_USAGE
}

mkdir -p "$EVIDENCE_DIR"
: > "$EVIDENCE_DIR/summary.txt"
wait_for_cli

case "${1:-all}" in
  all)
    run_gitea
    run_miniflux_control
    run_miniflux_failure
    ;;
  gitea) run_gitea ;;
  miniflux-control) run_miniflux_control ;;
  miniflux-failure) run_miniflux_failure ;;
  *) usage; exit 2 ;;
esac

cat "$EVIDENCE_DIR/summary.txt"
