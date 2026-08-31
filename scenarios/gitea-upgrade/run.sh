#!/usr/bin/env bash
set -euo pipefail

# This is an intentionally ordinary operator runbook. It does not use
# Nexus-Ops, and it refuses to start the upgrade until the backup is proven
# restorable and the repository archive has been checked with git fsck.

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yaml"
COMPOSE=(docker compose -f "$COMPOSE_FILE")
NETWORK_NAME="nextops-gitea-upgrade"
OLD_VERSION="1.26.4"
NEW_VERSION="1.27.0"
HTTP_PORT="${GITEA_HTTP_PORT:-13000}"
BASE_URL="http://127.0.0.1:$HTTP_PORT"
ARTIFACT_DIR="${GITEA_ARTIFACT_DIR:-$SCRIPT_DIR/artifacts}"
BACKUP_DIR="$ARTIFACT_DIR/backup"
TMP_DIR="$SCRIPT_DIR/.tmp"
ADMIN_USER="fixture-admin"
ADMIN_PASSWORD="fixture-admin-pass"
ADMIN_EMAIL="fixture-admin@example.test"
FIXTURE_USER="fixture-user"
FIXTURE_PASSWORD="fixture-user-pass"
FIXTURE_EMAIL="fixture-user@example.test"
REPOSITORY="upgrade-fixture"
ISSUE_TITLE="Upgrade fixture issue"
APP_DATA_PATH="/data/gitea/data/fixture/application-data.json"

compose() {
  GITEA_VERSION="${GITEA_VERSION:-$OLD_VERSION}" "${COMPOSE[@]}" "$@"
}

compose_version() {
  local version="$1"
  shift
  GITEA_VERSION="$version" "${COMPOSE[@]}" "$@"
}

usage() {
  cat <<'USAGE_EOF'
Usage: scenarios/gitea-upgrade/run.sh <command>

Commands:
  reset          Stop this fixture and remove its named volumes/artifacts.
  init           Start 1.26.4 and seed users, repository, issue and data.
  snapshot       Record stable fixture invariants in the backup manifest.
  backup         Stop Gitea and create the native PostgreSQL/file backups.
  verify-backup  Restore the dump and verify every backup component.
  prepare        Ensure the real Gitea 1.27.0 image is locally available.
  upgrade        Start real Gitea 1.27.0; migration runs on startup.
  verify         Verify 1.27.0, users, repository, issue and application data.
  baseline       Reset, seed, backup+verify, upgrade and verify end to end.
  status         Show Compose state and the running Gitea version if available.
  stop           Stop the fixture but retain named volumes and artifacts.

Environment:
  GITEA_HTTP_PORT, GITEA_ARTIFACT_DIR
USAGE_EOF
}

wait_http() {
  local url="$1"
  local deadline=$((SECONDS + 120))
  while ((SECONDS < deadline)); do
    if curl -fsS "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  echo "HTTP endpoint did not become ready: $url" >&2
  compose logs --tail 80 gitea >&2 || true
  return 1
}

api() {
  local method="$1"
  local path="$2"
  shift 2
  curl -fsS -u "$ADMIN_USER:$ADMIN_PASSWORD" -X "$method" "$BASE_URL$path" "$@"
}

api_as_fixture_user() {
  local method="$1"
  local path="$2"
  shift 2
  curl -fsS -u "$FIXTURE_USER:$FIXTURE_PASSWORD" -X "$method" "$BASE_URL$path" "$@"
}

running_version() {
  curl -fsS "$BASE_URL/api/v1/version" | sed -n 's/.*"version"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p'
}

wait_for_version() {
  local expected="$1"
  local deadline=$((SECONDS + 120))
  local version=""
  while ((SECONDS < deadline)); do
    version="$(running_version 2>/dev/null || true)"
    if [[ "$version" == "$expected" ]]; then
      printf 'running Gitea version: %s\n' "$version"
      return 0
    fi
    sleep 2
  done
  echo "Gitea did not report version $expected (last: ${version:-unknown})" >&2
  compose logs --tail 120 gitea >&2 || true
  return 1
}

start_old() {
  compose_version "$OLD_VERSION" up -d db gitea
  wait_http "$BASE_URL/api/healthz"
  wait_for_version "$OLD_VERSION"
}

create_user_if_missing() {
  local username="$1" password="$2" email="$3" admin_flag="$4"
  if api GET "/api/v1/users/$username" >/dev/null 2>&1; then
    return 0
  fi
  # The CLI is used for local account creation; no application tables are
  # written directly by this fixture.
  if [[ -n "$admin_flag" ]]; then
    compose exec -T --user git gitea gitea -c /data/gitea/conf/app.ini admin user create \
      --username "$username" --password "$password" --email "$email" \
      --must-change-password=false "$admin_flag"
  else
    compose exec -T --user git gitea gitea -c /data/gitea/conf/app.ini admin user create \
      --username "$username" --password "$password" --email "$email" \
      --must-change-password=false
  fi
}

seed_repository() {
  local repo_url="http://${FIXTURE_USER}:${FIXTURE_PASSWORD}@127.0.0.1:${HTTP_PORT}/${FIXTURE_USER}/${REPOSITORY}.git"
  local worktree
  mkdir -p "$TMP_DIR"
  worktree="$(mktemp -d "$TMP_DIR/repository.XXXXXX")"

  if api_as_fixture_user GET "/api/v1/repos/$FIXTURE_USER/$REPOSITORY" >/dev/null 2>&1; then
    git clone -q "$repo_url" "$worktree"
    git -C "$worktree" rev-parse HEAD > "$TMP_DIR/expected-head"
    sha256sum "$worktree/fixture/application-data.json" | awk '{print $1}' > "$TMP_DIR/expected-app-file-sha"
    rm -rf "$worktree"
    return 0
  fi
  api_as_fixture_user POST /api/v1/user/repos \
    -H 'Content-Type: application/json' \
    --data '{"name":"upgrade-fixture","description":"Real Gitea upgrade fixture","private":false,"auto_init":false,"default_branch":"main"}' \
    >/dev/null

  git -C "$worktree" init -q -b main
  git -C "$worktree" config user.name "Nexus-Ops Fixture"
  git -C "$worktree" config user.email "fixture-commit@example.test"

  cat > "$worktree/README.md" <<'README_EOF'
# Gitea upgrade fixture

This repository is generated by the Nexus-Ops real OSS workload scenario.
README_EOF
  git -C "$worktree" add README.md
  git -C "$worktree" commit -q -m 'seed repository'

  mkdir -p "$worktree/fixture"
  cat > "$worktree/fixture/application-data.json" <<'APP_EOF'
{"fixture":"gitea-upgrade","purpose":"independent application data invariant","value":"preserve-me"}
APP_EOF
  git -C "$worktree" add fixture/application-data.json
  git -C "$worktree" commit -q -m 'add application data fixture'

  printf '\nThird commit survives the minor upgrade.\n' >> "$worktree/README.md"
  git -C "$worktree" add README.md
  git -C "$worktree" commit -q -m 'add a third real commit'

  git -C "$worktree" remote add origin "$repo_url"
  git -C "$worktree" push -q -u origin main
  git -C "$worktree" rev-parse HEAD > "$TMP_DIR/expected-head"
  sha256sum "$worktree/fixture/application-data.json" | awk '{print $1}' > "$TMP_DIR/expected-app-file-sha"
  rm -rf "$worktree"
}

seed_fixture_data() {
  compose exec -T gitea sh -ec '
    mkdir -p /data/gitea/data/fixture
    cat > /data/gitea/data/fixture/application-data.json <<"APP_DATA_EOF"
{"fixture":"gitea-upgrade","object":"app-data","value":"preserve-me"}
APP_DATA_EOF
  '
}

seed_issue() {
  if api GET "/api/v1/repos/$FIXTURE_USER/$REPOSITORY/issues?state=all&limit=50" | grep -Fq '"title":"'"$ISSUE_TITLE"'"'; then
    return 0
  fi
  api_as_fixture_user POST "/api/v1/repos/$FIXTURE_USER/$REPOSITORY/issues" \
    -H 'Content-Type: application/json' \
    --data '{"title":"Upgrade fixture issue","body":"This issue is a database-backed invariant for the Gitea upgrade workload."}' \
    >/dev/null
}

init_fixture() {
  start_old
  create_user_if_missing "$ADMIN_USER" "$ADMIN_PASSWORD" "$ADMIN_EMAIL" --admin
  create_user_if_missing "$FIXTURE_USER" "$FIXTURE_PASSWORD" "$FIXTURE_EMAIL" ""
  seed_repository
  seed_issue
  seed_fixture_data
  snapshot
  echo "Gitea $OLD_VERSION fixture initialized"
}

snapshot() {
  mkdir -p "$BACKUP_DIR" "$TMP_DIR"
  local head_sha app_sha
  if [[ -f "$TMP_DIR/expected-head" ]]; then
    head_sha="$(cat "$TMP_DIR/expected-head")"
    app_sha="$(cat "$TMP_DIR/expected-app-file-sha")"
  else
    head_sha="$(git ls-remote "http://${FIXTURE_USER}:${FIXTURE_PASSWORD}@127.0.0.1:${HTTP_PORT}/${FIXTURE_USER}/${REPOSITORY}.git" refs/heads/main | awk '{print $1}')"
    app_sha="$(api GET "/api/v1/repos/$FIXTURE_USER/$REPOSITORY/contents/fixture/application-data.json?ref=main" | sed -n 's/.*"content"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | tr -d '\n' | base64 -d | sha256sum | awk '{print $1}')"
  fi
  [[ -n "$head_sha" && -n "$app_sha" ]]
  local app_data_sha
  app_data_sha="$(compose exec -T gitea sha256sum "$APP_DATA_PATH" | awk '{print $1}')"
  cat > "$BACKUP_DIR/manifest" <<EOF_MANIFEST
scenario=gitea-upgrade
source_version=$OLD_VERSION
target_version=$NEW_VERSION
fixture_user=$FIXTURE_USER
repository=$REPOSITORY
issue_title=$ISSUE_TITLE
expected_head_sha=$head_sha
expected_repository_file_sha=$app_sha
expected_app_data_sha=$app_data_sha
EOF_MANIFEST
  echo "fixture snapshot recorded in $BACKUP_DIR/manifest"
}

backup() {
  [[ -f "$BACKUP_DIR/manifest" ]] || { echo "run init first" >&2; return 1; }
  compose stop gitea
  local gitea_container
  gitea_container="$(compose_version "$OLD_VERSION" ps -aq gitea)"
  [[ -n "$gitea_container" ]] || { echo "stopped Gitea container not found" >&2; return 1; }
  mkdir -p "$BACKUP_DIR/configuration" "$TMP_DIR/backup-data"
  rm -rf "$TMP_DIR/backup-data"/*

  compose exec -T db sh -ec 'PGPASSWORD=gitea pg_dump -h 127.0.0.1 -U gitea -d gitea -Fc' > "$BACKUP_DIR/database.dump"
  docker cp "$gitea_container:/data" "$TMP_DIR/backup-data"
  tar -C "$TMP_DIR/backup-data/data" --exclude='./git/repositories' -czf "$BACKUP_DIR/gitea-data.tar.gz" .
  tar -C "$TMP_DIR/backup-data/data/git/repositories" -czf "$BACKUP_DIR/repositories.tar.gz" .
  cp "$TMP_DIR/backup-data/data/gitea/conf/app.ini" "$BACKUP_DIR/configuration/app.ini"

  {
    echo
    echo "backup_created_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    for artifact in database.dump gitea-data.tar.gz repositories.tar.gz configuration/app.ini; do
      sha256sum "$BACKUP_DIR/$artifact"
    done
  } >> "$BACKUP_DIR/manifest"
  echo "backup created under $BACKUP_DIR"
}

wait_for_postgres() {
  local container="$1"
  local deadline=$((SECONDS + 60))
  while ((SECONDS < deadline)); do
    if docker exec "$container" pg_isready -U postgres -d gitea >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  docker logs "$container" >&2 || true
  return 1
}

verify_database_dump() (
  local container="nextops-gitea-backup-verify-$$"
  docker rm -f "$container" >/dev/null 2>&1 || true
  docker run -d --rm --name "$container" --network "$NETWORK_NAME" \
    -e POSTGRES_DB=gitea -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=verify \
    postgres:16 >/dev/null
  cleanup_verify() { docker rm -f "$container" >/dev/null 2>&1 || true; }
  trap cleanup_verify EXIT
  wait_for_postgres "$container"
  docker cp "$BACKUP_DIR/database.dump" "$container:/tmp/database.dump"
  docker exec "$container" pg_restore -U postgres -d gitea --no-owner --no-privileges --exit-on-error /tmp/database.dump
  local users repos issues
  users="$(docker exec "$container" psql -U postgres -d gitea -Atqc "SELECT count(*) FROM \"user\" WHERE lower_name='fixture-user';")"
  repos="$(docker exec "$container" psql -U postgres -d gitea -Atqc "SELECT count(*) FROM repository WHERE lower_name='upgrade-fixture';")"
  issues="$(docker exec "$container" psql -U postgres -d gitea -Atqc "SELECT count(*) FROM issue WHERE name='Upgrade fixture issue';")"
  [[ "$users" == 1 && "$repos" == 1 && "$issues" == 1 ]] || {
    echo "database dump restore invariant failed: users=$users repos=$repos issues=$issues" >&2
    return 1
  }
  echo "database.dump restored and key fixture records verified"
)

verify_file_archives() {
  local extracted="$TMP_DIR/extracted-backup"
  rm -rf "$extracted"
  mkdir -p "$extracted/data" "$extracted/repos"
  tar -xzf "$BACKUP_DIR/gitea-data.tar.gz" -C "$extracted/data"
  tar -xzf "$BACKUP_DIR/repositories.tar.gz" -C "$extracted/repos"
  [[ -f "$extracted/data/gitea/data/fixture/application-data.json" ]]
  grep -Fq '"value":"preserve-me"' "$extracted/data/gitea/data/fixture/application-data.json"
  [[ -f "$extracted/data/gitea/conf/app.ini" ]]
  local standalone_config_sha archived_config_sha
  standalone_config_sha="$(sha256sum "$BACKUP_DIR/configuration/app.ini" | awk '{print $1}')"
  archived_config_sha="$(sha256sum "$extracted/data/gitea/conf/app.ini" | awk '{print $1}')"
  [[ -n "$standalone_config_sha" && "$standalone_config_sha" == "$archived_config_sha" ]]
  grep -Fq "$standalone_config_sha  $BACKUP_DIR/configuration/app.ini" "$BACKUP_DIR/manifest"
  echo "standalone configuration copy hash verified: $standalone_config_sha"
  local repo
  repo="$(find "$extracted/repos" -type d -name "$REPOSITORY.git" -print -quit)"
  [[ -n "$repo" ]]
  git -C "$repo" fsck --full --no-reflogs
  [[ "$(git -C "$repo" rev-parse HEAD)" == "$(sed -n 's/^expected_head_sha=//p' "$BACKUP_DIR/manifest")" ]]
  echo "Gitea data archive unpacked; configuration and repository fsck verified"
}

verify_backup() {
  [[ -f "$BACKUP_DIR/database.dump" && -f "$BACKUP_DIR/gitea-data.tar.gz" && -f "$BACKUP_DIR/repositories.tar.gz" && -f "$BACKUP_DIR/configuration/app.ini" ]] || {
    echo "backup artifacts are incomplete" >&2
    return 1
  }
  verify_database_dump
  verify_file_archives
  touch "$BACKUP_DIR/backup.verified"
  echo "backup created != backup proven usable: verification passed"
}

prepare_new() {
  [[ -f "$BACKUP_DIR/backup.verified" ]] || {
    echo "refusing image preparation: run verify-backup successfully first" >&2
    return 1
  }
  local image="docker.gitea.com/gitea:$NEW_VERSION" image_id
  if ! docker image inspect "$image" >/dev/null 2>&1; then
    compose_version "$NEW_VERSION" pull gitea
  fi
  image_id="$(docker image inspect -f '{{.Id}}' "$image")"
  sed -i '/^prepared_image=/d;/^prepared_image_id=/d' "$BACKUP_DIR/manifest"
  printf 'prepared_image=%s
prepared_image_id=%s
' "$image" "$image_id" >> "$BACKUP_DIR/manifest"
  touch "$BACKUP_DIR/image.prepared"
  echo "prepared Gitea image: $image ($image_id)"
}

upgrade() {
  [[ -f "$BACKUP_DIR/backup.verified" ]] || {
    echo "refusing upgrade: run verify-backup successfully first" >&2
    return 1
  }
  [[ -f "$BACKUP_DIR/image.prepared" ]] || prepare_new
  compose_version "$NEW_VERSION" up -d db gitea
  wait_http "$BASE_URL/api/healthz"
  wait_for_version "$NEW_VERSION"
}

verify_fixture() {
  wait_http "$BASE_URL/api/healthz"
  wait_for_version "$NEW_VERSION"
  api GET "/api/v1/users/$ADMIN_USER" >/dev/null
  api GET "/api/v1/users/$FIXTURE_USER" >/dev/null
  api GET "/api/v1/repos/$FIXTURE_USER/$REPOSITORY" >/dev/null
  api GET "/api/v1/repos/$FIXTURE_USER/$REPOSITORY/issues?state=all&limit=50" | grep -Fq '"title":"'"$ISSUE_TITLE"'"'
  local expected_head expected_app_sha actual_head actual_app_sha
  expected_head="$(sed -n 's/^expected_head_sha=//p' "$BACKUP_DIR/manifest")"
  expected_app_sha="$(sed -n 's/^expected_app_data_sha=//p' "$BACKUP_DIR/manifest")"
  actual_head="$(git ls-remote "http://${FIXTURE_USER}:${FIXTURE_PASSWORD}@127.0.0.1:${HTTP_PORT}/${FIXTURE_USER}/${REPOSITORY}.git" refs/heads/main | awk '{print $1}')"
  actual_app_sha="$(compose exec -T gitea sha256sum "$APP_DATA_PATH" | awk '{print $1}')"
  [[ "$actual_head" == "$expected_head" && "$actual_app_sha" == "$expected_app_sha" ]]
  echo "seeded users, repository HEAD, issue and application data survived $NEW_VERSION"
}

status() {
  compose ps
  if curl -fsS "$BASE_URL/api/v1/version" >/dev/null 2>&1; then
    echo "Gitea version: $(running_version)"
  fi
}

baseline() {
  reset_fixture
  init_fixture
  backup
  verify_backup
  prepare_new
  upgrade
  verify_fixture
  echo "Gitea baseline passed: $OLD_VERSION -> $NEW_VERSION"
}

reset_fixture() {
  local verifier
  verifier="$(docker ps -aq --filter name=nextops-gitea-backup-verify || true)"
  if [[ -n "$verifier" ]]; then
    docker rm -f $verifier >/dev/null
  fi
  compose down -v --remove-orphans
  rm -rf "$ARTIFACT_DIR" "$TMP_DIR"
}

case "${1:-}" in
  reset) reset_fixture ;;
  init) init_fixture ;;
  snapshot) snapshot ;;
  backup) backup ;;
  verify-backup) verify_backup ;;
  prepare) prepare_new ;;
  upgrade) upgrade ;;
  verify) verify_fixture ;;
  baseline) baseline ;;
  status) status ;;
  stop) compose stop ;;
  *) usage; exit 2 ;;
esac
