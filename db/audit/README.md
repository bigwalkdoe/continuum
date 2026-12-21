# Data Integrity Audit / Dry Run (read-only)

These scripts are **read-only**. They do not delete or modify data.

## Phase 1 — Audit

```bash
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f db/audit/data_integrity_audit.sql
```

## Phase 2 — Dry-run plan

```bash
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f db/audit/data_integrity_dry_run.sql
```

## Backup / restore (confirm before Phase 4)

```bash
# Backup
pg_dump --format=custom --file continuum.backup "$DATABASE_URL"

# Restore (to a NEW/empty database)
createdb continuum_restore
pg_restore --clean --if-exists --no-owner --dbname "$DATABASE_URL_RESTORE" continuum.backup
```

Do not run destructive cleanup without a verified backup and an explicit reviewed apply script.
