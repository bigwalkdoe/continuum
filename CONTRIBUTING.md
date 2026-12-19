# Contributing to Continuum

Thanks for your interest in contributing.

## Before you start

- For bugs, include reproduction steps, expected vs actual behavior, and environment details.
- For features, explain the problem/use case before proposing a solution.
- Keep changes focused and small when possible.

## Development setup

Prerequisites: Rust 1.100+ and (optionally) Docker with Docker Compose.

```bash
git clone https://github.com/bigwalkdoe/continuum.git
cd continuum
cargo build --workspace
```

## Quality checks

Run relevant checks before opening a PR:

```bash
cargo fmt --all --check
cargo clippy --workspace -- -D warnings
cargo test --workspace
```

Or run all three through the helper script:

```bash
./scripts/dev.sh check
```

## Pull requests

- Create a branch from `main`.
- Write clear commit messages.
- Update docs/tests when behavior changes.
- Describe what changed and how it was verified.

## Reporting security issues

Do not open public issues for security vulnerabilities. See [SECURITY.md](SECURITY.md).
