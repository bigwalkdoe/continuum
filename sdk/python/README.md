# continuum-sdk-py

Typed synchronous Python client for the Continuum memory plane (admin HTTP API).

## Install

```bash
pip install continuum-sdk-py
```

Development, from this repository:

```bash
cd sdk/python
python -m pip install -e '.[test]'
python -m pytest tests/unit -q
```

Requires Python 3.9+ and `httpx`. The package is Apache-2.0.

## Configuration

```python
from continuum_sdk import ContinuumClient

client = ContinuumClient(
    base_url="https://continuum-platform.fly.dev",
    token="...",  # or set CONTINUUM_API_URL / CONTINUUM_API_TOKEN
)
```

`base_url` is the API origin (no path prefix). The client sends the token as a
bearer token and never logs it. It performs no automatic retries; `create` and
`ingest` are idempotent by natural key, so retrying those is safe, but
lifecycle writes should not be retried blindly.

## Minimal agent loop

```python
from continuum_sdk import ContinuumClient

client = ContinuumClient(base_url=..., token=...)

workspace = client.create_workspace("agent-workspace")
memory = client.ingest(
    workspace.id,
    memory_type="note",
    title="task output",
    content="the result",
)
memory = client.accept_memory(memory.id)
memory = client.verify_memory(memory.id, verified=True, force=True)
memory = client.activate_memory(memory.id)

session = client.start_session(workspace.id, objective="complete the task")
checkpoint = client.create_checkpoint(
    session.id,
    summary="done",
    project_state={"step": "final"},
    source_event_cursor=42,
)
compiled = client.compile_context(
    workspace.id,
    task_description="complete the task",
    token_budget=2000,
)
print(compiled.package.id, len(compiled.items))
```

`POST /ingest` returns `idempotent` (`False` when this call created the
memory, `True` when it matched an existing natural key) and the stable memory
id. `create_memory` is likewise idempotent by natural key and returns the
existing memory.

## Errors

- `ApiError` is raised for HTTP error responses. It carries `status`,
  `message` (the API's `error` text when present), and `body` (raw response).
  A read-only token used for a write raises `ApiError` with status 403; an
  unknown memory raises 404; an invalid workspace returns 400 with
  `workspace not found`; malformed JSON/syntax returns 400, while a valid JSON
  body missing a required field returns 422 from the JSON extractor.
- `TransportError` is raised for connection failures, timeouts, and a 200
  response with invalid JSON. It is distinct from `ApiError`.
- `ConfigurationError` is raised when the base URL or token is missing.

Scope and lifecycle enforcement remain server-side; the SDK does not widen
scope and never retries automatically. See the repository docs (`docs/SDK.md`)
and the shared contract catalog (`sdk-contracts/scenarios.json`).

## Tests

```bash
python -m pytest tests/unit -q      # mock transport, request shaping/errors
# against a live stack:
source /tmp/opencode/continuum-sdk-contracts/env   # or: scripts/sdk-contract-stack.sh env
python -m pytest tests/contract -q
```

Contract tests are skipped with a clear message when `SDK_API_BASE`/
`SDK_API_TOKEN` are unset. The shared scenario catalog is authoritative; see
`sdk-contracts/README.md`.