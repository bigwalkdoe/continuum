//! Apply the numbered SQL migration chain in `db/migrations/`.
//!
//! Intended to run as a deploy `release_command` so the schema reaches
//! PostgreSQL before new app machines receive traffic. Applied files are
//! recorded in `schema_migrations`; a session advisory lock prevents
//! overlapping runs (e.g. concurrent deploys) from applying the same file
//! twice.
//!
//! Usage:
//!   continuum-migrate [--dir db/migrations]        # apply pending migrations
//!   continuum-migrate --status                     # show applied/pending
//!   continuum-migrate --baseline                   # mark current files applied
//!                                                  # WITHOUT executing (bootstrap
//!                                                  # an existing environment that
//!                                                  # was migrated manually)
//!
//! `--baseline` is only for environments that already have every file in
//! `--dir` applied; never point it at an empty or foreign database.

use std::path::{Path, PathBuf};

use anyhow::{anyhow, Context, Result};
use clap::Parser;
use sqlx::postgres::{PgConnection, PgPoolOptions};
use sqlx::Executor;

/// Stable advisory-lock key for migration runs.
const LOCK_KEY: i64 = 0x636F_6E74_756F; // "contu"

/// Tracking table recording which migration files have been applied.
const TRACKING_DDL: &str = "
    CREATE TABLE IF NOT EXISTS schema_migrations (
        filename TEXT PRIMARY KEY,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )";

/// File name without path, for tracking/logs.
fn file_name(path: &Path) -> String {
    path.file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default()
        .to_string()
}

/// INSERT that records one applied migration, as a literal. The filename is
/// a repo-controlled migration file name and single quotes are escaped, so
/// this is safe to inline (callers wrap it in `AssertSqlSafe`).
fn record_literal(filename: &str) -> String {
    let escaped = filename.replace('\'', "''");
    format!(
        "INSERT INTO schema_migrations (filename) VALUES ('{escaped}') \
         ON CONFLICT (filename) DO NOTHING;"
    )
}

/// Whether `line` is a standalone transaction statement (`BEGIN`/`COMMIT`,
/// optionally followed by a semicolon and whitespace).
fn is_tx_keyword(line: &str, keyword: &str) -> bool {
    let t = line.trim();
    let t = t.strip_suffix(';').unwrap_or(t).trim();
    t.eq_ignore_ascii_case(keyword)
}

/// Build the script that applies `sql` and records it in
/// `schema_migrations`, keeping both in one transaction where the file
/// allows it. PostgreSQL commits each statement on its own unless a
/// transaction is open, so a plain append could commit the DDL without
/// its record (or leave the record in an unclosed transaction).
///
/// - File ends with `COMMIT`: the record goes immediately before it.
/// - File has a `COMMIT` but not last: the file is left as-is and the
///   record appended (already-committed work is not revertible here).
/// - File opens with a top-level `BEGIN` and no `COMMIT`: append the
///   record and close the transaction.
/// - Otherwise: wrap the file and record in an explicit transaction.
///
/// Files that manage their own transaction internally (a `DO $$ ... $$`
/// block) are not treated as transaction statements; they must be
/// idempotent by contract.
fn with_record(sql: &str, record: &str) -> String {
    let lines: Vec<&str> = sql.lines().collect();
    let meaningful = |i: usize| {
        let t = lines[i].trim();
        !t.is_empty() && !t.starts_with("--")
    };
    let last = (0..lines.len()).rev().find(|&i| meaningful(i));
    let first = (0..lines.len()).find(|&i| meaningful(i));
    let has_commit = lines.iter().any(|&l| is_tx_keyword(l, "COMMIT"));

    match last {
        Some(i) if is_tx_keyword(lines[i], "COMMIT") => {
            // Insert the record before the file's own COMMIT so the
            // migration and its record commit together.
            let mut out = String::new();
            for (j, line) in lines.iter().enumerate() {
                if j == i {
                    out.push_str(record);
                    out.push('\n');
                }
                out.push_str(line);
                out.push('\n');
            }
            out
        }
        Some(_) if has_commit => format!("{sql}\n{record}"),
        _ => {
            if first.is_some_and(|i| is_tx_keyword(lines[i], "BEGIN")) {
                format!("{sql}\n{record}\nCOMMIT;")
            } else {
                format!("BEGIN;\n{sql}\n{record}\nCOMMIT;")
            }
        }
    }
}

/// Execute a SQL script (one or more statements) on `conn`. `raw_sql`
/// sends the script text as-is; the script is repo-controlled and passed
/// through `AssertSqlSafe` (the lint's audited escape hatch for dynamic
/// SQL). Transaction boundaries are handled by `with_record`.
async fn apply_sql(conn: &mut PgConnection, sql: &str) -> Result<()> {
    conn.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_string())))
        .await
        .context("executing SQL")?;
    Ok(())
}

#[derive(Parser, Debug)]
struct Cli {
    /// Directory containing the numbered `.sql` migration files.
    #[arg(long, default_value = "db/migrations")]
    dir: PathBuf,

    /// Mark every migration in `--dir` as applied without executing it.
    /// Only for environments that already have the full chain applied.
    #[arg(long, conflicts_with = "status")]
    baseline: bool,

    /// Print applied/pending state and exit without changing anything.
    #[arg(long)]
    status: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let database_url = std::env::var("DATABASE_URL")
        .context("DATABASE_URL is required (PostgreSQL connection string)")?;
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&database_url)
        .await
        .context("connecting to Postgres")?;
    run(&pool, &cli.dir, cli.baseline, cli.status).await
}

async fn run(pool: &sqlx::PgPool, dir: &Path, baseline: bool, status_only: bool) -> Result<()> {
    let files = migration_files(dir)?;
    sqlx::query(TRACKING_DDL)
        .execute(pool)
        .await
        .context("creating schema_migrations")?;

    let mut conn = pool.acquire().await.context("acquiring connection")?;
    // Session-level advisory lock, held until this connection closes.
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(LOCK_KEY)
        .execute(&mut *conn)
        .await
        .context("acquiring migration advisory lock")?;

    let outcome = run_locked(&mut conn, &files, baseline, status_only).await;

    let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(LOCK_KEY)
        .execute(&mut *conn)
        .await;
    outcome
}

async fn run_locked(
    conn: &mut PgConnection,
    files: &[PathBuf],
    baseline: bool,
    status_only: bool,
) -> Result<()> {
    let applied: Vec<String> =
        sqlx::query_scalar::<_, String>("SELECT filename FROM schema_migrations")
            .fetch_all(&mut *conn)
            .await?;

    if status_only {
        for f in files {
            let name = file_name(f);
            if applied.iter().any(|a| a == &name) {
                println!("applied   {name}");
            } else {
                println!("pending   {name}");
            }
        }
        let pending = files.len() - applied.len();
        println!("--- {} applied, {pending} pending ---", applied.len());
        return Ok(());
    }

    if baseline {
        let missing: Vec<&PathBuf> = files
            .iter()
            .filter(|f| !applied.iter().any(|a| a == &file_name(f)))
            .collect();
        if missing.is_empty() {
            println!(
                "baseline: nothing to mark (all {} already applied)",
                files.len()
            );
            return Ok(());
        }
        println!(
            "baseline: marking {} migration(s) as applied WITHOUT executing:",
            missing.len()
        );
        for f in &missing {
            println!("  {}", file_name(f));
        }
        for f in &missing {
            apply_sql(&mut *conn, &record_literal(&file_name(f)))
                .await
                .with_context(|| format!("recording {}", file_name(f)))?;
        }
        println!("baseline done. These were assumed already applied; verify that is true for this environment.");
        return Ok(());
    }

    let mut pending_count = 0;
    for f in files {
        let name = file_name(f);
        if applied.iter().any(|a| a == &name) {
            continue;
        }
        pending_count += 1;
        println!("applying  {name}");
        let sql = std::fs::read_to_string(f).with_context(|| format!("reading {}", f.display()))?;
        let script = with_record(&sql, &record_literal(&name));
        apply_sql(&mut *conn, &script)
            .await
            .with_context(|| format!("executing {name} with record"))?;
    }

    if pending_count == 0 {
        println!("schema up to date ({} migrations applied)", files.len());
    } else {
        println!("applied {pending_count} migration(s)");
    }
    Ok(())
}

fn migration_files(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .with_context(|| format!("reading migration dir {}", dir.display()))?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "sql"))
        .collect();
    files.sort();
    if files.is_empty() {
        return Err(anyhow!(
            "no .sql migration files found in {}",
            dir.display()
        ));
    }
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn with_record_inserts_before_file_commit() {
        let sql = "CREATE TABLE a (id int);\nCOMMIT;";
        let record = record_literal("a.sql");
        let script = with_record(sql, &record);
        assert!(script.contains(&format!("{record}\nCOMMIT;")));
        assert!(!script.contains(";;"));
        assert!(!script.contains("BEGIN;"));
    }

    #[test]
    fn with_record_wraps_file_without_transaction() {
        let script = with_record("CREATE TABLE b (id int);", "RECORD");
        assert_eq!(script, "BEGIN;\nCREATE TABLE b (id int);\nRECORD\nCOMMIT;");
    }

    #[test]
    fn with_record_closes_open_transaction() {
        let script = with_record("BEGIN;\nCREATE TABLE c (id int);", "RECORD");
        assert_eq!(script, "BEGIN;\nCREATE TABLE c (id int);\nRECORD\nCOMMIT;");
    }

    #[test]
    fn with_record_appends_after_middle_commit() {
        let sql = "BEGIN;\nCREATE TABLE d (id int);\nCOMMIT;\nCREATE TABLE e (id int);";
        let script = with_record(sql, "RECORD");
        assert!(script.starts_with("BEGIN;\nCREATE TABLE d"));
        assert!(script.contains("\nCOMMIT;\nCREATE TABLE e (id int);\nRECORD"));
        assert_eq!(script.matches("BEGIN;").count(), 1);
    }

    #[test]
    fn real_014_script_is_self_contained() {
        let sql = std::fs::read_to_string("../db/migrations/014_node_identity_rls.sql").unwrap();
        let script = with_record(&sql, "RECORD");
        assert!(script.starts_with("BEGIN;"), "script: {}", script.len());
        assert!(script.contains("CREATE POLICY node_identity_global"));
        assert!(
            !script.contains("001_project"),
            "script len {}",
            script.len()
        );
        assert!(script.ends_with("RECORD\nCOMMIT;"));
    }

    #[test]
    fn record_literal_escapes_quotes() {
        let sql = record_literal("001_it's.sql");
        assert!(sql.contains("001_it''s.sql"));
        assert!(sql.contains("ON CONFLICT (filename) DO NOTHING"));
    }

    #[test]
    fn migration_files_sorted_and_filtered() {
        let dir =
            std::env::temp_dir().join(format!("continuum-migrate-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("002_b.sql"), "").unwrap();
        std::fs::write(dir.join("001_a.sql"), "").unwrap();
        std::fs::write(dir.join("ignore.txt"), "").unwrap();
        let files = migration_files(&dir).unwrap();
        let names: Vec<String> = files.iter().map(|f| file_name(f)).collect();
        assert_eq!(names, vec!["001_a.sql", "002_b.sql"]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn migration_files_errors_when_empty() {
        let dir =
            std::env::temp_dir().join(format!("continuum-migrate-empty-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        assert!(migration_files(&dir).is_err());
        std::fs::remove_dir_all(&dir).ok();
    }
}
