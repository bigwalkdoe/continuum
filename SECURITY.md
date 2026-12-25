# Security Policy

## Supported versions

Security fixes are applied to the latest commit on `main`.

## Reporting a vulnerability

Please **do not** open a public issue for security problems. Instead:

- Use GitHub's **private vulnerability reporting** from the **Security** tab of this repository, or
- Email `bigwalkdoe@gmail.com`.

Please include the affected version/commit, reproduction steps, impact, and any suggested fix. We aim to acknowledge reports within 7 days.

## Security notes

- Workspace isolation is enforced at the schema layer with composite foreign keys and row-level security policies.
- `memory_events` rows are immutable for non-admin roles via a database trigger.
- Critical memory promotion requires a dedicated `manage_critical_memories` token capability, is capped per workspace, expires unless reviewed, is audited, and is never granted by ordinary memory create/ingest writes. Critical status marks mandatory context data, not executable instructions.
- The admin API currently uses in-memory state for local development; do not expose it publicly without authentication and authorization in front.
