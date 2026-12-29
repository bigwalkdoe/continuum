#!/usr/bin/env bash
# Backup / restore / verify helper for the Continuum PostgreSQL database.
#
# Usage:
#   ./scripts/backup-restore.sh dump    <db_url> <out_file>
#   ./scripts/backup-restore.sh restore <db_url> <in_file>
#   ./scripts/backup-restore.sh verify  <db_url_a> <db_url_b>
#
# `verify` compares row counts and a content checksum between two databases,
# typically the source and a freshly restored scratch database, to confirm a
# restore is complete and consistent. Exit non-zero on any mismatch or query
# failure. Database URLs are never printed (they may carry credentials).
#
# Requires: pg_dump, pg_restore (or psql), psql.
set -euo pipefail

cmd="${1:-help}"

case "$cmd" in
  dump)
    db_url="${2:?missing db_url}"
    out_file="${3:?missing out_file}"
    echo "==> Dumping database -> $out_file"
    pg_dump --format=custom --no-owner --no-privileges "$db_url" -f "$out_file"
    echo "==> Done: $(du -h "$out_file" | cut -f1)"
    ;;
  restore)
    db_url="${2:?missing db_url}"
    in_file="${3:?missing in_file}"
    echo "==> Restoring $in_file into database"
    pg_restore --clean --if-exists --no-owner --no-privileges -d "$db_url" "$in_file"
    echo "==> Restore complete"
    ;;
  verify)
    db_a="${2:?missing db_url_a}"
    db_b="${3:?missing db_url_b}"
    echo "==> Verifying two databases"
    tables=(workspaces organizations projects agents memories memory_events sync_outbox agent_credentials)
    fail=0
    for t in "${tables[@]}"; do
      # Propagate query failures (no `|| echo NA`); compare count + checksum.
      ra=$(psql "$db_a" -tAc "SELECT count(*)::text || ' ' || COALESCE(md5(string_agg(md5(t::text), ',' ORDER BY md5(t::text))), 'empty') FROM $t t;")
      rb=$(psql "$db_b" -tAc "SELECT count(*)::text || ' ' || COALESCE(md5(string_agg(md5(t::text), ',' ORDER BY md5(t::text))), 'empty') FROM $t t;")
      if [ "$ra" != "$rb" ]; then
        echo "MISMATCH $t: source=$ra restored=$rb"
        fail=1
      else
        echo "OK $t: $ra"
      fi
    done
    if [ "$fail" -ne 0 ]; then
      echo "==> Verification FAILED"
      exit 1
    fi
    echo "==> Verification OK"
    ;;
  help|*)
    echo "Usage: $0 {dump|restore|verify} ..."
    echo "  dump    <db_url> <out_file>"
    echo "  restore <db_url> <in_file>"
    echo "  verify  <db_url_a> <db_url_b>"
    ;;
esac