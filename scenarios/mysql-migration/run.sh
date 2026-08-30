#!/usr/bin/env bash
set -euo pipefail

# This runbook intentionally kills only the scenario's Engine container.
# It leaves the two MySQL volumes intact so recovery can inspect durable state.

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd -- "$SCRIPT_DIR/../.." && pwd)"
COMPOSE=(docker compose -f "$SCRIPT_DIR/docker-compose.yaml")
CLI_BIN="${CLI_BIN:-$ROOT_DIR/bin/nexus-cli}"
SERVER_ADDR="${SERVER_ADDR:-127.0.0.1:${NEXUS_GRPC_PORT:-15051}}"
FIXTURE_DB_ARGS=(--protocol=TCP -h 127.0.0.1 -u fixture -pfixture migration_fixture)

compose() {
  "${COMPOSE[@]}" "$@"
}

cli() {
  "$CLI_BIN" --no-color --server "$SERVER_ADDR" "$@"
}

usage() {
  cat <<'EOF'
Usage: scenarios/mysql-migration/run.sh <command>

Commands:
  reset    Remove this scenario's containers and database volumes.
  control  Run the migration to completion and verify the schema change.
  crash    Apply the side effect, SIGKILL Engine, restart it, and verify LOST.
  check    Query the fixture database independently of Nexus-Ops.
  stop     Stop the scenario without removing its database volumes.

Environment:
  CLI_BIN, SERVER_ADDR, NEXUS_GRPC_PORT, NEXUS_HEALTH_PORT
EOF
}

require_cli() {
  (cd "$ROOT_DIR" && make build)
}

wait_for_cli() {
  local deadline=$((SECONDS + 90))
  while (( SECONDS < deadline )); do
    if cli workflow list --limit 1 >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  echo "Nexus-Ops gRPC endpoint did not become ready: $SERVER_ADDR" >&2
  return 1
}

wait_for_status() {
  local workflow_id="$1"
  local expected="$2"
  local deadline=$((SECONDS + 90))
  local output
  while (( SECONDS < deadline )); do
    output="$(cli workflow status "$workflow_id" 2>&1 || true)"
    if grep -q "$expected" <<<"$output"; then
      printf '%s\n' "$output"
      return 0
    fi
    sleep 2
  done
  printf '%s\n' "$output" >&2
  echo "workflow $workflow_id did not reach $expected" >&2
  return 1
}

fixture_query() {
  compose exec -T fixture-db mysql "${FIXTURE_DB_ARGS[@]}" -N -B -e "$1"
}

check_fixture() {
  local has_column evidence_count
  has_column="$(fixture_query "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = 'migration_fixture' AND table_name = 'app_records' AND column_name = 'migration_marker';")"
  evidence_count="$(fixture_query "SELECT COUNT(*) FROM migration_evidence WHERE migration_name = 'add_migration_marker';")"
  printf 'fixture app_records.migration_marker: %s\n' "$([[ "$has_column" == 1 ]] && echo PRESENT || echo ABSENT)"
  printf 'fixture migration evidence rows: %s\n' "$evidence_count"
  [[ "$has_column" == 1 && "$evidence_count" == 1 ]]
}

start_stack() {
  compose up -d --build
  wait_for_cli
}

cleanup_attempt_containers() {
  local containers
  containers="$(docker ps -aq --filter 'network=nextops-mysql-migration' --filter 'name=nexusops-att-')"
  if [[ -z "$containers" ]]; then
    return 0
  fi
  while read -r container; do
    [[ -z "$container" ]] || docker rm -f "$container" >/dev/null
  done <<<"$containers"
}

submit_workflow() {
  local workflow_file="$1"
  local output
  output="$(cli workflow submit "$workflow_file")"
  printf '%s\n' "$output"
  grep -Eo 'wf-[0-9]+' <<<"$output" | head -n1
}

run_control() {
  require_cli
  start_stack
  local workflow_id attempts
  workflow_id="$(submit_workflow "$SCRIPT_DIR/workflow-control.yaml" | tail -n1)"
  wait_for_status "$workflow_id" SUCCEEDED
  check_fixture
  attempts="$(cli workflow attempts "$workflow_id" mysql-schema-migration)"
  printf '%s\n' "$attempts"
  grep -q 'Attempt #1' <<<"$attempts"
  grep -q 'SUCCEEDED' <<<"$attempts"
  echo "control run passed: $workflow_id"
}

run_crash() {
  require_cli
  start_stack
  local workflow_id attempts attempt_id log_output
  workflow_id="$(submit_workflow "$SCRIPT_DIR/workflow-crash.yaml" | tail -n1)"

  local deadline=$((SECONDS + 90))
  while (( SECONDS < deadline )); do
    if check_fixture >/dev/null 2>&1; then
      break
    fi
    sleep 1
  done
  check_fixture
  echo "external side effect observed; allowing persisted event logs to drain"
  sleep 2

  echo "SIGKILL engine container"
  compose kill -s SIGKILL engine
  echo "restart Engine and run Recovery"
  compose up -d engine
  wait_for_cli
  wait_for_status "$workflow_id" FAILED

  attempts="$(cli workflow attempts "$workflow_id" mysql-schema-migration)"
  printf '%s\n' "$attempts"
  grep -q 'LOST' <<<"$attempts"
  [[ "$(grep -cE 'Attempt #[0-9]+' <<<"$attempts")" == 1 ]]

  attempt_id="$(grep -Eo 'att-[^[:space:]]+' <<<"$attempts" | head -n1)"
  [[ -n "$attempt_id" ]]
  log_output="$(cli workflow logs "$attempt_id" --limit 100 --forward)"
  printf '%s\n' "$log_output"
  grep -q 'start' <<<"$log_output"
  check_fixture

  echo
  echo "crash run passed: workflow=$workflow_id attempt=$attempt_id status=LOST attempts=1"
  echo "The fixture side effect remains in MySQL while Nexus-Ops records only an unknown result."
}

case "${1:-}" in
  reset)
    cleanup_attempt_containers
    compose down -v --remove-orphans
    ;;
  control)
    run_control
    ;;
  crash)
    run_crash
    ;;
  check)
    check_fixture
    ;;
  stop)
    compose stop
    ;;
  *)
    usage
    exit 2
    ;;
esac
