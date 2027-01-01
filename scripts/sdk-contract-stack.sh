#!/usr/bin/env bash
#
# Shared Docker Compose harness for the SDK contract suite.
#
# Brings up an isolated Postgres + admin API stack (its own project, volume,
# container names, and host ports) and applies every migration before the API
# starts. The API connects as the restricted `continuum_app` role so RLS is
# enforced, while migrations run as the Postgres superuser.
#
# Usage:
#   scripts/sdk-contract-stack.sh up      # build, reset, migrate, wait for /health
#   scripts/sdk-contract-stack.sh smoke   # run a compact curl smoke against the stack
#   scripts/sdk-contract-stack.sh down    # tear down and remove the stack volume
#   scripts/sdk-contract-stack.sh status  # print the base URL and health
#   scripts/sdk-contract-stack.sh env     # print exports for the running stack
#
# Environment:
#   SDKC_WORK_DIR       scratch/env directory (default /tmp/opencode/continuum-sdk-contracts)
#   SDKC_API_PORT       host port for the API (default 18181)
#   SDKC_POSTGRES_PORT  host port for Postgres (default 15533, not used by the API)
#   SDKC_KEEP_DATA=1    do not reset the stack volume on `up`
#
# The generated env file (mode 600) contains the contract tokens. Do not commit
# it; it lives outside the repository by default.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORK_DIR="${SDKC_WORK_DIR:-/tmp/opencode/continuum-sdk-contracts}"
COMPOSE_PROJECT="continuum-sdk-contracts"
API_PORT="${SDKC_API_PORT:-18181}"
POSTGRES_PORT="${SDKC_POSTGRES_PORT:-15533}"
GENERATED_COMPOSE="$WORK_DIR/docker-compose.generated.yml"
ENV_FILE="$WORK_DIR/env"

log() { printf '[sdk-contracts] %s\n' "$*" >&2; }
die() { printf '[sdk-contracts] ERROR: %s\n' "$*" >&2; exit 1; }

need_docker() {
  command -v docker >/dev/null 2>&1 || die "docker is required"
  docker compose version >/dev/null 2>&1 || die "docker compose is required"
}

generate_compose() {
  mkdir -p "$WORK_DIR"
  # Derive from the checked-in stack so configuration stays in one place, but
  # isolate names/ports/project/volume so a developer's own stack is untouched.
  sed \
    -e 's/^    container_name: continuum-postgres$/    container_name: continuum-sdk-contracts-postgres/' \
    -e 's/^    container_name: continuum$/    container_name: continuum-sdk-contracts-api/' \
    -e 's/127\.0\.0\.1:15532:5432/127.0.0.1:15533:5432/' \
    -e 's/18081:8080/18181:8080/' \
    "$ROOT/docker-compose.yml" > "$GENERATED_COMPOSE"
}

compose() {
  docker compose \
    --project-directory "$ROOT" \
    -p "$COMPOSE_PROJECT" \
    -f "$GENERATED_COMPOSE" \
    "$@"
}

generate_tokens() {
  FULL_TOKEN="$(openssl rand -hex 32)"
  READ_TOKEN="$(openssl rand -hex 32)"
  SCOPED_TOKEN="$(openssl rand -hex 32)"
  # The runtime API uses the restricted app role created by migration 002 so
  # RLS is enforced; migrations run as the superuser in cmd_up.
  POSTGRES_PASSWORD="$(openssl rand -hex 24)"
  APP_PASSWORD="$(openssl rand -hex 24)"
  export CONTINUUM_POSTGRES_PASSWORD="$POSTGRES_PASSWORD"
  # The API rejects the repository-default app-role credentials, so give the
  # runtime connection string a per-stack password and rotate the role after
  # migrations create it (migration 002).
  export CONTINUUM_DATABASE_URL="postgresql://continuum_app:${APP_PASSWORD}@postgres:5432/continuum"
  # Well-formed but nonexistent org/workspace: exercises the API's
  # non-enumerating out-of-scope responses (400 workspace / 404 memory).
  SCOPED_ORG="00000000-0000-4000-8000-000000000000"
  SCOPED_WS="11111111-1111-4111-8111-111111111111"
  export CONTINUUM_API_TOKENS="$(cat <<JSON
[
  {"token":"${FULL_TOKEN}","organization_ids":["*"],"workspace_ids":["*"],"manage_orgs":true,"capabilities":["read","write","verify","promote","sync_admin"]},
  {"token":"${READ_TOKEN}","organization_ids":["*"],"workspace_ids":["*"],"manage_orgs":false,"capabilities":["read"]},
  {"token":"${SCOPED_TOKEN}","organization_ids":["${SCOPED_ORG}"],"workspace_ids":["${SCOPED_WS}"],"manage_orgs":false,"capabilities":["read","write","verify","promote","sync_admin"]}
]
JSON
)"
}

write_env_file() {
  umask 077
  cat > "$ENV_FILE" <<EOF
export SDK_API_BASE="http://127.0.0.1:${API_PORT}"
export SDK_API_TOKEN="${FULL_TOKEN}"
export SDK_API_READ_TOKEN="${READ_TOKEN}"
export SDK_API_SCOPED_TOKEN="${SCOPED_TOKEN}"
export SDK_API_SCOPED_ORG="${SCOPED_ORG}"
export SDK_API_SCOPED_WORKSPACE="${SCOPED_WS}"
export SDK_CONTRACT_DIR="${WORK_DIR}"
EOF
  chmod 600 "$ENV_FILE"
}

wait_for_postgres() {
  local deadline=$((SECONDS + 60))
  until compose exec -T postgres pg_isready -U continuum -d continuum >/dev/null 2>&1; do
    (( SECONDS < deadline )) || die "Postgres did not become ready in 60s"
    sleep 1
  done
}

wait_for_api() {
  local deadline=$((SECONDS + 90))
  until curl -fsS "http://127.0.0.1:${API_PORT}/health" >/dev/null 2>&1; do
    (( SECONDS < deadline )) || {
      compose logs --tail=120 continuum >&2 || true
      die "admin API did not become healthy in 90s"
    }
    sleep 1
  done
}

cmd_up() {
  need_docker
  generate_compose
  generate_tokens

  if [[ "${SDKC_KEEP_DATA:-0}" != "1" ]]; then
    compose down -v --remove-orphans >/dev/null 2>&1 || true
  fi

  log "building images (first run may take several minutes)"
  compose build

  log "starting Postgres"
  compose up -d postgres
  wait_for_postgres

  log "applying migrations as the Postgres superuser"
  # The runtime API must use the restricted app role (RLS); the migration
  # runner needs the superuser to create the role and policies.
  local super_url="postgresql://continuum:${CONTINUUM_POSTGRES_PASSWORD:?unset}@postgres:5432/continuum"
  # shellcheck disable=SC2016
  compose run --rm \
    -e DATABASE_URL="$super_url" \
    continuum continuum-migrate --dir /app/migrations

  log "rotating the app role password for the runtime connection string"
  compose exec -T postgres psql \
    "postgresql://continuum:${POSTGRES_PASSWORD}@localhost:5432/continuum" \
    -v ON_ERROR_STOP=1 \
    -c "ALTER ROLE continuum_app PASSWORD '${APP_PASSWORD}'"

  log "starting admin API"
  compose up -d continuum
  wait_for_api
  write_env_file
  log "ready: http://127.0.0.1:${API_PORT} (env: $ENV_FILE)"
}

cmd_smoke() {
  [[ -f "$ENV_FILE" ]] || die "no stack at $ENV_FILE; run '$0 up' first"
  # shellcheck disable=SC1090
  source "$ENV_FILE"
  command -v curl >/dev/null 2>&1 || die "curl is required"
  command -v jq >/dev/null 2>&1 || die "jq is required"

  local tmp body_tmp
  tmp="$(mktemp)"
  body_tmp="$(mktemp)"
  trap 'rm -f "$tmp" "$body_tmp"' EXIT

  api_json() {
    # api_json METHOD PATH [TOKEN|BODY] — token defaults to the full token;
    # pass __NONE__ in the token position for an unauthenticated call. The
    # body argument may be a file path or inline JSON.
    local method="$1" path="$2" token="${3:-$SDK_API_TOKEN}" body_arg="${4:-}"
    local args=(-s -o "$tmp" -w '%{http_code}' -X "$method" \
      -H 'content-type: application/json')
    if [[ "$token" != "__NONE__" && -n "$token" ]]; then
      args+=(-H "authorization: Bearer ${token}")
    fi
    if [[ -n "$body_arg" && -f "$body_arg" ]]; then
      args+=(--data-binary "@${body_arg}")
    elif [[ -n "$body_arg" ]]; then
      # Inline JSON body (or any string that is not a path).
      printf '%s' "$body_arg" > "$body_tmp"
      args+=(--data-binary "@${body_tmp}")
    elif [[ "$method" != "GET" && "$method" != "HEAD" ]]; then
      printf '{}' > "$body_tmp"
      args+=(--data-binary "@${body_tmp}")
    fi
    args+=("http://127.0.0.1:${API_PORT}${path}")
    curl "${args[@]}"
  }

  expect_status() {
    local label="$1" want="$2" got="$3"
    if [[ "$got" != "$want" ]]; then
      printf '[sdk-contracts] smoke FAIL %s: want %s got %s body: ' "$label" "$want" "$got" >&2
      cat "$tmp" >&2 || true
      exit 1
    fi
  }

  expect_json() {
    local label="$1" expr="$2"
    if ! jq -e "$expr" "$tmp" >/dev/null 2>&1; then
      printf '[sdk-contracts] smoke FAIL %s: %s\nbody: ' "$label" "$expr" >&2
      cat "$tmp" >&2 || true
      exit 1
    fi
  }

  local body org ws memory sid checkpoint pkg node seq
  body="$(mktemp)"

  # Bootstrap org/workspace with the full token.
  printf '{"name":"sdk-contract-smoke"}' > "$body"
  local code
  code="$(api_json POST /organizations "" "$body")"; expect_status "create org" 200 "$code"
  ORG="$(jq -r .id "$tmp")"
  printf '{"name":"sdk-contract-smoke-ws","organization_id":"%s"}' "$ORG" > "$body"
  code="$(api_json POST /workspaces "" "$body")"; expect_status "create workspace" 200 "$code"
  WS="$(jq -r .id "$tmp")"

  # Ingest is idempotent by natural key: same id, idempotent flag flips.
  printf '{"workspace_id":"%s","memory_type":"note","title":"smoke memory","content":"smoke content"}' "$WS" > "$body"
  code="$(api_json POST /ingest "" "$body")"; expect_status "ingest first" 200 "$code"
  expect_json "ingest first not idempotent" '.idempotent == false'
  MEMORY="$(jq -r .memory.id "$tmp")"
  code="$(api_json POST /ingest "" "$body")"; expect_status "ingest duplicate" 200 "$code"
  expect_json "ingest duplicate idempotent" '.idempotent == true'
  expect_json "ingest duplicate same id" '.memory.id == "'"$MEMORY"'"'

  # Happy lifecycle: accept -> verify (force, no evidence needed) -> activate.
  code="$(api_json POST "/memories/${MEMORY}/accept" "" '{}')"; expect_status "accept" 200 "$code"
  expect_json "accepted" '.lifecycle_status == "accepted"'
  code="$(api_json POST "/memories/${MEMORY}/verify" "" '{"verified":true,"force":true}')"; expect_status "verify" 200 "$code"
  expect_json "verified" '.lifecycle_status == "verified"'
  code="$(api_json POST "/memories/${MEMORY}/activate" "" '{}')"; expect_status "activate" 200 "$code"
  expect_json "active" '.lifecycle_status == "active"'

  # Session checkpoint and context compile.
  printf '{"workspace_id":"%s","objective":"smoke"}' "$WS" > "$body"
  code="$(api_json POST /sessions "" "$body")"; expect_status "start session" 201 "$code"
  SID="$(jq -r .id "$tmp")"
  printf '{"summary":"smoke checkpoint","source_event_cursor":7}' > "$body"
  code="$(api_json POST "/sessions/${SID}/checkpoints" "" "$body")"; expect_status "create checkpoint" 201 "$code"
  expect_json "checkpoint cursor" '.source_event_cursor == 7'
  code="$(api_json GET "/sessions/${SID}/checkpoints/latest" "")"; expect_status "latest checkpoint" 200 "$code"
  expect_json "latest checkpoint id" '.id != null'
  printf '{"workspace_id":"%s","task_description":"smoke task","token_budget":1000}' "$WS" > "$body"
  code="$(api_json POST /context "" "$body")"; expect_status "compile context" 200 "$code"
  PKG="$(jq -r .package.id "$tmp")"
  expect_json "context includes memory" '.items | any(.memory_id == "'"$MEMORY"'")'

  # Sync outbox and monotonic ack.
  code="$(api_json GET "/sync/outbox?workspace_id=${WS}" "")"; expect_status "list outbox" 200 "$code"
  expect_json "outbox non-empty" 'length > 0'
  seq="$(jq -r 'map(.sequence_number) | max' "$tmp")"
  node="00000000-0000-4000-8000-0000000000aa"
  printf '{"node_id":"%s","workspace_id":"%s","sequence_number":%s}' "$node" "$WS" "$seq" > "$body"
  code="$(api_json POST /sync/ack "" "$body")"; expect_status "ack sync" 200 "$code"
  expect_json "ack advances cursor" '.last_acknowledged_sequence == '"$seq"

  # Authz and not-found behavior.
  code="$(api_json GET /memories __NONE__ '')"; expect_status "missing token 401" 401 "$code"
  printf '{"workspace_id":"%s","memory_type":"note","title":"denied","content":"denied"}' "$WS" > "$body"
  code="$(api_json POST /memories "$SDK_API_READ_TOKEN" "$body")"; expect_status "read token 403" 403 "$code"
  code="$(api_json GET "/memories/00000000-0000-4000-8000-000000000000" "")"; expect_status "missing memory 404" 404 "$code"
  code="$(api_json POST /memories "" '{"workspace_id":"00000000-0000-4000-8000-000000000000","memory_type":"note","title":"missing workspace","content":"non-enumerating workspace error"}')"; expect_status "missing workspace 400" 400 "$code"
  # The scoped token cannot see the full token's workspace or memory, and the
  # response must not distinguish that from a genuinely missing resource.
  code="$(api_json POST /memories "$SDK_API_SCOPED_TOKEN" "{\"workspace_id\":\"${WS}\",\"memory_type\":\"note\",\"title\":\"scoped workspace\",\"content\":\"scoped token must not write this workspace\"}")"; expect_status "scoped workspace 400" 400 "$code"
  code="$(api_json GET "/memories/${MEMORY}" "$SDK_API_SCOPED_TOKEN" '')"; expect_status "scoped memory 404" 404 "$code"

  rm -f "$body"
  trap - EXIT
  log "smoke PASS (org=$ORG workspace=$WS memory=$MEMORY)"
}

cmd_down() {
  need_docker
  if [[ -f "$GENERATED_COMPOSE" ]]; then
    compose down -v --remove-orphans >/dev/null 2>&1 || true
  fi
  rm -f "$ENV_FILE"
  log "down"
}

cmd_status() {
  [[ -f "$ENV_FILE" ]] || die "no running stack; run '$0 up' first"
  # shellcheck disable=SC1090
  source "$ENV_FILE"
  local code
  code="$(curl -s -o /dev/null -w '%{http_code}' "$SDK_API_BASE/health" || true)"
  printf 'base=%s health=%s\n' "$SDK_API_BASE" "$code"
}

cmd_env() {
  [[ -f "$ENV_FILE" ]] || die "no running stack; run '$0 up' first"
  cat "$ENV_FILE"
}

case "${1:-}" in
  up) cmd_up ;;
  smoke) cmd_smoke ;;
  down) cmd_down ;;
  status) cmd_status ;;
  env) cmd_env ;;
  *)
    sed -n '2,25p' "$0" | sed 's/^# \{0,1\}//'
    exit 2
    ;;
esac