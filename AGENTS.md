# Agent Instructions — continuum

## Purpose

Agent Continuity Infrastructure: durable memory, verifiable knowledge, and persistent operational state for AI agents.

## Architecture

Top-level layout:

- `.dockerignore`
- `.editorconfig`
- `.gitattributes`
- `.github`
- `.gitignore`
- `AGENTS.md`
- `CODEOWNERS`
- `CONTRIBUTING.md`
- `Cargo.lock`
- `Cargo.toml`
- `Dockerfile`
- `Dockerfile.postgres`
- `LICENSE`
- `README.md`
- `SECURITY.md`
- `continuum/`
- `crates/`
- `db/`

See `README.md` for usage and `CONTRIBUTING.md` (if present) for contribution flow.
For deeper design/architecture notes, use the docs that are part of the public product surface.

## Common commands

- `cargo build`
- `cargo test`
- `cargo clippy --all-targets -- -D warnings`
- `cargo fmt --check`
- `cargo run --bin continuum-migrate -- --dir db/migrations`   # apply pending migrations (records in schema_migrations); `--baseline` only when bootstrapping an existing env

If a command is not available or the repo uses a different toolchain, follow the
CI workflow (`.github/workflows/`) and the project README; the canonical check
is whatever CI runs on the default branch.

## Conventions

- Keep changes minimal, focused, and reviewable.
- Match the surrounding style, naming, and error-handling patterns.
- Add or update tests for behavior changes; do not skip failing tests without explanation.
- Update this file when build/test commands or architecture change materially.
- Commit atomically with a clear message; do not mix unrelated refactors.

## Security

- Never commit secrets, credentials, `.env` files, or private keys.
- Follow the repo's authentication/authorization and trust-boundary rules.
- Run the available security scan (e.g. gitleaks) and CI before pushing.
- Treat external input as untrusted; validate at boundaries.

## Before changing

1. Read `README.md` and any `CONTRIBUTING.md`; inspect the relevant code and tests.
2. Identify the smallest change that solves the problem.
3. Run the relevant build/test/lint commands above (and CI locally if practical).
4. Report what changed, what was verified, and any residual risk.
