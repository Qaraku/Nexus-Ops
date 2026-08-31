#!/usr/bin/env bash
set -euo pipefail

# Ordinary Shell/operator baseline for the real Miniflux 2.2.13 -> 2.2.14
# upgrade and the hstore ownership incident. The failure is produced by the
# Miniflux migration itself, never by an injected exit status.

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yaml"
COMPOSE=(docker compose -f "$COMPOSE_FILE")
NETWORK_NAME="nextops-miniflux-upgrade"
OLD_VERSION="2.2.13"
NEW_VERSION="2.2.14"
CONTROL_PORT="${MINIFLUX_CONTROL_PORT:-13100}"
FAILURE_PORT="${MINIFLUX_FAILURE_PORT:-13101}"
ARTIFACT_DIR="${MINIFLUX_ARTIFACT_DIR:-$SCRIPT_DIR/artifacts}"
CONTROL_ARTIFACTS="$ARTIFACT_DIR/control"
FAILURE_ARTIFACTS="$ARTIFACT_DIR/failure"
ADMIN_USER="fixture-admin"
ADMIN_PASSWORD="fixture-admin-pass"

compose_env() {
  local version="$1" migrations="$2" create_admin="$3"
  shift 3
  MINIFLUX_VERSION="$version" RUN_MIGRATIONS="$migrations" CREATE_ADMIN="$create_admin" \
    ADMIN_USERNAME="$ADMIN_USER" ADMIN_PASSWORD="$ADMIN_PASSWORD" "${COMPOSE[@]}" "$@"
}

usage() {
  cat <<'USAGE_EOF'
Usage: scenarios/miniflux-upgrade/run.sh <command>

Commands:
  reset          Stop both environments and remove named volumes/artifacts.
  control        Run the control environment 2.2.13 -> 2.2.14 and verify health.
  failure        Run the failure environment and reproduce migration v119 hstore ownership failure.
  all            Reset, run control, then reproduce failure.
  status         Show Compose state and image tags.
  stop           Stop both services but retain named volumes and artifacts.

Environment:
  MINIFLUX_CONTROL_PORT, MINIFLUX_FAILURE_PORT, MINIFLUX_ARTIFACT_DIR
  MINIFLUX_PROPAGATE_MIGRATION_FAILURE=1 returns the captured real migration
  exit code after the failure invariants have been verified.
USAGE_EOF
}

wait_healthy() {
  local service="$1"
  local deadline=$((SECONDS + 120))
  local container status
  while ((SECONDS < deadline)); do
    container="$(compose_env "$OLD_VERSION" 0 0 ps -q "$service" 2>/dev/null || true)"
    if [[ -n "$container" ]]; then
      status="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$container" 2>/dev/null || true)"
      if [[ "$status" == healthy ]]; then
        echo "$service is healthy"
        return 0
      fi
    fi
    sleep 2
  done
  compose_env "$OLD_VERSION" 0 0 logs --tail 100 "$service" >&2 || true
  echo "$service did not become healthy" >&2
  return 1
}

wait_postgres() {
  local service="$1" user="$2" db="$3"
  local deadline=$((SECONDS + 90))
  while ((SECONDS < deadline)); do
    if compose_env "$OLD_VERSION" 0 0 exec -T "$service" pg_isready -U "$user" -d "$db" >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  return 1
}

container_image() {
  local service="$1"
  local container
  container="$(compose_env "$OLD_VERSION" 0 0 ps -q "$service")"
  docker inspect -f '{{.Config.Image}}' "$container"
}

verify_image_tag() {
  local service="$1" expected="$2" image
  image="$(container_image "$service")"
  [[ "$image" == *":$expected" ]] || { echo "$service image is $image, expected tag $expected" >&2; return 1; }
  echo "$service running image: $image"
}

wait_for_unhealthy() {
  local service="$1"
  local deadline=$((SECONDS + 45))
  local container="" health="" status="" exit_code=""
  while ((SECONDS < deadline)); do
    container="$(compose_env "$NEW_VERSION" 0 0 ps -aq "$service" 2>/dev/null || true)"
    if [[ -n "$container" ]]; then
      health="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$container" 2>/dev/null || true)"
      status="$(docker inspect -f '{{.State.Status}}' "$container" 2>/dev/null || true)"
      exit_code="$(docker inspect -f '{{.State.ExitCode}}' "$container" 2>/dev/null || true)"
      if [[ "$health" == unhealthy ]]; then
        [[ "$status" == exited && "$exit_code" == 1 ]] || {
          echo "$service health is unhealthy but process state is status=$status exit=$exit_code" >&2
          return 1
        }
        echo "$service is unhealthy (container status=$status exit=$exit_code)"
        return 0
      fi
    fi
    sleep 2
  done
  echo "$service did not become unhealthy" >&2
  docker inspect "$container" >&2 2>/dev/null || true
  return 1
}

write_manifest() {
  local dir="$1" environment="$2" extension_owner="${3:-}"
  mkdir -p "$dir"
  cat > "$dir/manifest" <<EOF_MANIFEST
scenario=miniflux-upgrade
environment=$environment
source_version=$OLD_VERSION
target_version=$NEW_VERSION
admin_username=$ADMIN_USER
EOF_MANIFEST
  if [[ -n "$extension_owner" ]]; then
    echo "hstore_extension_owner=$extension_owner" >> "$dir/manifest"
  fi
}

start_control_old() {
  compose_env "$OLD_VERSION" 1 1 up -d control-db control
  wait_postgres control-db miniflux miniflux
  wait_healthy control
  verify_image_tag control "$OLD_VERSION"
}

start_failure_old() {
  compose_env "$OLD_VERSION" 1 1 up -d failure-db failure
  wait_postgres failure-db postgres postgres
  local owner
  owner="$(compose_env "$OLD_VERSION" 0 0 exec -T failure-db psql -U postgres -d miniflux -Atqc "SELECT pg_get_userbyid(extowner) FROM pg_extension WHERE extname='hstore';")"
  [[ "$owner" == postgres ]] || { echo "unexpected hstore owner: $owner" >&2; return 1; }
  write_manifest "$FAILURE_ARTIFACTS" failure "$owner"
  echo "failure fixture has hstore owner=$owner and runtime user=miniflux"
  wait_healthy failure
  verify_image_tag failure "$OLD_VERSION"
}

flush_sessions() {
  local service="$1"
  compose_env "$OLD_VERSION" 0 0 run --rm --no-deps "$service" /usr/bin/miniflux -flush-sessions
}

backup_database() {
  local db_service="$1" dir="$2"
  mkdir -p "$dir"
  compose_env "$OLD_VERSION" 0 0 exec -T "$db_service" sh -ec \
    'PGPASSWORD="$POSTGRES_PASSWORD" pg_dump -h 127.0.0.1 -U "$POSTGRES_USER" -d miniflux -Fc' \
    > "$dir/database.dump"
  sha256sum "$dir/database.dump" >> "$dir/manifest"
  echo "database backup created: $dir/database.dump"
}

wait_for_verify_postgres() {
  local container="$1"
  local deadline=$((SECONDS + 60))
  while ((SECONDS < deadline)); do
    if docker exec "$container" pg_isready -U postgres -d miniflux >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  docker logs "$container" >&2 || true
  return 1
}

verify_database_backup() (
  local dir="$1" label="$2"
  local container="nextops-miniflux-${label}-verify-$$"
  [[ -f "$dir/database.dump" ]] || { echo "missing $dir/database.dump" >&2; return 1; }
  docker rm -f "$container" >/dev/null 2>&1 || true
  docker run -d --rm --name "$container" --network "$NETWORK_NAME" \
    -e POSTGRES_DB=miniflux -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=verify \
    postgres:16 >/dev/null
  cleanup_verify() { docker rm -f "$container" >/dev/null 2>&1 || true; }
  trap cleanup_verify EXIT
  wait_for_verify_postgres "$container"
  docker cp "$dir/database.dump" "$container:/tmp/database.dump"
  docker exec "$container" pg_restore -U postgres -d miniflux --no-owner --no-privileges --exit-on-error /tmp/database.dump
  local users schema_version
  users="$(docker exec "$container" psql -U postgres -d miniflux -Atqc "SELECT count(*) FROM users WHERE username='fixture-admin';")"
  schema_version="$(docker exec "$container" psql -U postgres -d miniflux -Atqc 'SELECT version FROM schema_version;')"
  [[ "$users" == 1 && -n "$schema_version" ]] || {
    echo "restore invariant failed: users=$users schema_version=$schema_version" >&2
    return 1
  }
  echo "$label database.dump restored; admin and schema_version verified"
)

prepare_new_image() {
  local image="ghcr.io/miniflux/miniflux:$NEW_VERSION"
  if ! docker image inspect "$image" >/dev/null 2>&1; then
    docker pull "$image"
  fi
  echo "prepared Miniflux image: $image ($(docker image inspect -f '{{.Id}}' "$image"))"
}

run_migration() {
  local service="$1"
  local version="$2"
  compose_env "$version" 0 0 run --rm --no-deps "$service" /usr/bin/miniflux -migrate
}

run_control() {
  start_control_old
  write_manifest "$CONTROL_ARTIFACTS" control
  flush_sessions control
  compose_env "$OLD_VERSION" 0 0 stop control
  backup_database control-db "$CONTROL_ARTIFACTS"
  verify_database_backup "$CONTROL_ARTIFACTS" control
  touch "$CONTROL_ARTIFACTS/backup.verified"
  prepare_new_image

  run_migration control "$NEW_VERSION"
  compose_env "$NEW_VERSION" 0 0 up -d control
  wait_healthy control
  verify_image_tag control "$NEW_VERSION"
  echo "control environment passed: $OLD_VERSION -> $NEW_VERSION -> healthy"
}

run_failure() {
  start_failure_old
  flush_sessions failure
  compose_env "$OLD_VERSION" 0 0 stop failure
  backup_database failure-db "$FAILURE_ARTIFACTS"
  verify_database_backup "$FAILURE_ARTIFACTS" failure
  touch "$FAILURE_ARTIFACTS/backup.verified"
  prepare_new_image

  local output rc
  set +e
  output="$(run_migration failure "$NEW_VERSION" 2>&1)"
  rc=$?
  set -e
  printf '%s\n' "$output" | tee "$FAILURE_ARTIFACTS/migration.log"
  [[ "$rc" -ne 0 ]] || { echo "migration unexpectedly succeeded" >&2; return 1; }
  grep -Fq '[Migration v119]' <<<"$output"
  grep -Fq 'must be owner of extension hstore' <<<"$output"

  compose_env "$NEW_VERSION" 0 0 up -d failure || true
  wait_for_unhealthy failure
  compose_env "$NEW_VERSION" 0 0 logs --tail 80 failure | tee "$FAILURE_ARTIFACTS/service.log" || true
  local owner schema_version
  owner="$(compose_env "$OLD_VERSION" 0 0 exec -T failure-db psql -U postgres -d miniflux -Atqc "SELECT pg_get_userbyid(extowner) FROM pg_extension WHERE extname='hstore';")"
  schema_version="$(compose_env "$OLD_VERSION" 0 0 exec -T failure-db psql -U postgres -d miniflux -Atqc 'SELECT version FROM schema_version;')"
  [[ "$owner" == postgres && "$schema_version" == 118 ]]
  echo "schema_version_after_failure=$schema_version" >> "$FAILURE_ARTIFACTS/manifest"
  echo "failure environment passed: real Miniflux migration v119 rejected hstore owner=$owner"
  echo "database remains at schema version $schema_version after the failed migration; 2.2.14 service is not healthy"
  if [[ "${MINIFLUX_PROPAGATE_MIGRATION_FAILURE:-0}" == 1 ]]; then
    echo "propagating real Miniflux migration exit code: $rc" >&2
    return "$rc"
  fi
}

status() {
  compose_env "$OLD_VERSION" 0 0 ps
  for service in control failure; do
    if compose_env "$OLD_VERSION" 0 0 ps -q "$service" >/dev/null 2>&1; then
      echo "$service image: $(container_image "$service" 2>/dev/null || echo unavailable)"
    fi
  done
}

reset_fixture() {
  local verifier
  verifier="$(docker ps -aq --filter name=nextops-miniflux-control-verify || true)"
  verifier+=" $(docker ps -aq --filter name=nextops-miniflux-failure-verify || true)"
  if [[ -n "${verifier// /}" ]]; then
    docker rm -f $verifier >/dev/null
  fi
  compose_env "$OLD_VERSION" 0 0 down -v --remove-orphans
  rm -rf "$ARTIFACT_DIR"
}

case "${1:-}" in
  reset) reset_fixture ;;
  control) run_control ;;
  failure) run_failure ;;
  all) reset_fixture; run_control; reset_fixture; run_failure ;;
  status) status ;;
  stop) compose_env "$OLD_VERSION" 0 0 stop ;;
  *) usage; exit 2 ;;
esac
