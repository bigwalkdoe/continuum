#!/usr/bin/env bash
# Dev helper for Continuum.
#
# Usage:
#   ./scripts/dev.sh build        # build the workspace
#   ./scripts/dev.sh test         # run the test suite
#   ./scripts/dev.sh run          # run the admin API locally
#   ./scripts/dev.sh up           # start postgres + app via docker compose
#   ./scripts/dev.sh down         # stop docker compose services
#   ./scripts/dev.sh fmt          # check formatting
#   ./scripts/dev.sh clippy       # run clippy with warnings denied
set -euo pipefail

cd "$(dirname "$0")/.."

cmd="${1:-help}"

case "$cmd" in
  build)
    echo "==> Building workspace"
    cargo build --workspace
    ;;
  test)
    echo "==> Running tests"
    cargo test --workspace
    ;;
  run)
    echo "==> Running admin API on http://127.0.0.1:8080"
    cargo run --bin continuum -- --host 127.0.0.1 --port 8080
    ;;
  up)
    echo "==> Starting postgres + continuum via docker compose"
    docker compose up -d
    echo "==> Admin API: http://localhost:18081"
    echo "==> Postgres: localhost:15532 (db=continuum, user=continuum)"
    ;;
  down)
    echo "==> Stopping docker compose services"
    docker compose down
    ;;
  fmt)
    echo "==> Checking formatting"
    cargo fmt --all --check
    ;;
  clippy)
    echo "==> Running clippy (warnings denied)"
    cargo clippy --workspace -- -D warnings
    ;;
  check)
    echo "==> Running fmt + clippy + test"
    cargo fmt --all --check
    cargo clippy --workspace -- -D warnings
    cargo test --workspace
    ;;
  help|*)
    echo "Usage: $0 {build|test|run|up|down|fmt|clippy|check|help}"
    ;;
esac
