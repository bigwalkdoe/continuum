#!/usr/bin/env python3
"""Minimal agent loop against a local Continuum stack.

Creates a personal workspace, ingests and promotes a memory, links it to a
second memory with a relation, records a session checkpoint, compiles a context
package, and acknowledges the sync outbox. Exits 0 on success.

Configuration: CONTINUUM_API_URL / CONTINUUM_API_TOKEN (or the SDK_API_*
variables used by the contract harness). No automatic retries are performed.
"""

from __future__ import annotations

import os
import sys
import uuid

from continuum_sdk import ApiError, ContinuumClient


def _config() -> tuple[str, str]:
    base = os.environ.get("CONTINUUM_API_URL") or os.environ.get("SDK_API_BASE")
    token = os.environ.get("CONTINUUM_API_TOKEN") or os.environ.get("SDK_API_TOKEN")
    if not base or not token:
        print(
            "Set CONTINUUM_API_URL and CONTINUUM_API_TOKEN "
            "(or SDK_API_BASE / SDK_API_TOKEN) first.",
            file=sys.stderr,
        )
        raise SystemExit(2)
    return base.rstrip("/"), token


def main() -> int:
    base, token = _config()
    node_id = "00000000-0000-4000-8000-0000000000aa"

    try:
        with ContinuumClient(base, token=token) as client:
            workspace = client.create_workspace(f"agent-demo-{uuid.uuid4().hex[:8]}")
            print(f"workspace: {workspace.id}")

            first = client.ingest(
                workspace.id,
                memory_type="note",
                title="task output",
                content="the agent produced this result",
            )
            print(f"ingested: {first.memory.id} (idempotent={first.idempotent})")

            first = client.accept_memory(first.memory.id)
            first = client.verify_memory(first.id, verified=True, force=True)
            first = client.activate_memory(first.id)
            print(f"lifecycle: {first.lifecycle_status}")

            second = client.create_memory(
                workspace.id,
                memory_type="note",
                title="supporting context",
                content="supporting evidence for the result",
            )
            relation = client.create_relation(
                workspace.id,
                source_memory_id=second.id,
                target_memory_id=first.id,
                relation_type="SUPPORTS",
                confidence=0.8,
            )
            print(f"relation: {relation.id} ({relation.relation_type})")

            session = client.start_session(workspace.id, objective="complete the task")
            checkpoint = client.create_checkpoint(
                session.id,
                summary="task complete",
                project_state={"step": "final"},
                task_state={"phase": "done"},
                source_event_cursor=1,
            )
            latest = client.latest_checkpoint(session.id)
            print(
                "checkpoint: "
                f"{latest.id} (sequence={latest.sequence_number}, "
                f"cursor={latest.source_event_cursor})"
            )
            client.end_session(session.id)

            compiled = client.compile_context(
                workspace.id,
                task_description="complete the task",
                token_budget=2000,
            )
            print(
                "context: "
                f"{compiled.package.id} with {len(compiled.items)} items "
                f"(budget_exceeded={compiled.budget_exceeded})"
            )

            entries = client.list_sync_outbox(workspace.id, limit=100)
            if entries:
                cursor = client.ack_sync(
                    node_id,
                    workspace.id,
                    max(entry.sequence_number for entry in entries),
                )
                print(
                    "sync: acked through "
                    f"{cursor.last_acknowledged_sequence} "
                    f"({len(entries)} outbox entries)"
                )
            else:
                print("sync: no outbox entries")

            print(f"packages: {len(client.list_context_packages(workspace.id))}")
            print(f"memories: {len(client.list_memories())}")
    except ApiError as exc:
        print(f"API error {exc.status}: {exc.message}", file=sys.stderr)
        if exc.body:
            print(exc.body, file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())