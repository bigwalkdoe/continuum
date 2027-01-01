"""Unit tests for the Python client: request shaping, result parsing, and errors.

These tests use httpx.MockTransport (no network) and assert the exact request
shaping the admin API expects, plus the client's error mapping. Contract
behavior against a real API lives in tests/contract and the shared catalog.
"""

from __future__ import annotations

import json

import httpx
import pytest

from continuum_sdk import (
    API_VERSION,
    Checkpoint,
    ConfigurationError,
    ContinuumClient,
    IngestResult,
    TransportError,
    Memory,
    Relation,
    ApiError,
)


def _handler(routes):
    """routes: (method, path) -> response payload, Exception, or (status, text)."""
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        key = (request.method, request.url.path)
        if key not in routes:
            return httpx.Response(404, json={"error": f"no mock for {key}"})
        outcome = routes[key]
        if isinstance(outcome, Exception):
            raise outcome
        if isinstance(outcome, tuple) and len(outcome) == 2 and isinstance(outcome[1], str):
            status, text = outcome
            return httpx.Response(status, text=text, headers={"content-type": "application/json"})
        status, payload = 200, outcome
        return httpx.Response(status, json=payload)

    return handler, calls


def _client(routes, **kwargs):
    handler, calls = _handler(routes)
    client = ContinuumClient(
        "http://api.test",
        token="test-token",
        transport=httpx.MockTransport(handler),
        **kwargs,
    )
    return client, calls


MEMORY = {
    "id": "11111111-1111-4111-8111-111111111111",
    "workspace_id": "22222222-2222-4222-8222-222222222222",
    "project_id": None,
    "memory_type": "note",
    "title": "title",
    "content": "content",
    "lifecycle_status": "candidate",
    "verification_status": "unverified",
    "authority": "admin_api",
    "critical": False,
    "created_at": "2027-01-01T00:00:00Z",
}


def test_api_version_constant():
    assert API_VERSION == "v0.1"


def test_create_memory_sends_auth_path_and_body():
    client, calls = _client({("POST", "/memories"): MEMORY})
    memory = client.create_memory(
        workspace_id=MEMORY["workspace_id"],
        memory_type="note",
        title="title",
        content="content",
    )
    assert isinstance(memory, Memory)
    assert memory.id == MEMORY["id"]
    assert len(calls) == 1
    request = calls[0]
    assert request.method == "POST"
    assert request.url.path == "/memories"
    assert request.headers["authorization"] == "Bearer test-token"
    assert request.headers["content-type"] == "application/json"
    assert json.loads(request.content) == {
        "workspace_id": MEMORY["workspace_id"],
        "memory_type": "note",
        "title": "title",
        "content": "content",
    }


def test_create_memory_includes_optional_project_id():
    client, calls = _client({("POST", "/memories"): MEMORY})
    client.create_memory(
        workspace_id=MEMORY["workspace_id"],
        memory_type="note",
        title="t",
        content="c",
        project_id="33333333-3333-4333-8333-333333333333",
    )
    assert json.loads(calls[0].content)["project_id"] == "33333333-3333-4333-8333-333333333333"


def test_ingest_parses_idempotent_and_source_event_id():
    client, _ = _client(
        {
            ("POST", "/ingest"): {
                "memory": MEMORY,
                "idempotent": True,
                "source_event_id": "33333333-3333-4333-8333-333333333333",
            }
        }
    )
    result = client.ingest(
        workspace_id=MEMORY["workspace_id"],
        memory_type="note",
        title="title",
        content="content",
        source_ref="src-1",
    )
    assert isinstance(result, IngestResult)
    assert result.idempotent is True
    assert result.source_event_id == "33333333-3333-4333-8333-333333333333"
    assert isinstance(result.memory, Memory)


def test_ingest_optional_fields_are_omitted_when_unset():
    client, calls = _client({("POST", "/ingest"): {"memory": MEMORY, "idempotent": False}})
    client.ingest(
        workspace_id=MEMORY["workspace_id"],
        memory_type="note",
        title="title",
        content="content",
    )
    body = json.loads(calls[0].content)
    assert "project_id" not in body
    assert "source_ref" not in body


def test_lifecycle_paths_and_bodies():
    routes = {
        ("POST", "/memories/11111111-1111-4111-8111-111111111111/accept"): MEMORY,
        ("POST", "/memories/11111111-1111-4111-8111-111111111111/verify"): MEMORY,
        ("POST", "/memories/11111111-1111-4111-8111-111111111111/activate"): MEMORY,
        ("POST", "/memories/11111111-1111-4111-8111-111111111111/supersede"): MEMORY,
        ("POST", "/memories/11111111-1111-4111-8111-111111111111/contest"): MEMORY,
        ("POST", "/memories/11111111-1111-4111-8111-111111111111/archive"): MEMORY,
        ("POST", "/memories/11111111-1111-4111-8111-111111111111/merge"): MEMORY,
    }
    client, calls = _client(routes)
    mid = MEMORY["id"]
    client.accept_memory(mid)
    client.verify_memory(mid, verified=False, force=True)
    client.activate_memory(mid)
    client.supersede_memory(mid, "44444444-4444-4444-8444-444444444444", reason="replaced")
    client.contest_memory(mid, contested=True)
    client.archive_memory(mid)
    client.merge_memory(mid, "44444444-4444-4444-8444-444444444444")

    bodies = [json.loads(c.content) if c.content else None for c in calls]
    assert bodies[1] == {"verified": False, "force": True}
    assert bodies[3] == {
        "superseded_by": "44444444-4444-4444-8444-444444444444",
        "reason": "replaced",
    }
    assert bodies[4] == {"contested": True}
    assert bodies[5] is None
    assert bodies[6] == {"target_memory_id": "44444444-4444-4444-8444-444444444444"}
    assert all(c.headers["authorization"] == "Bearer test-token" for c in calls)


def test_relation_operations():
    relation = {
        "id": "55555555-5555-4555-8555-555555555555",
        "workspace_id": MEMORY["workspace_id"],
        "source_memory_id": MEMORY["id"],
        "target_memory_id": "66666666-6666-4666-8666-666666666666",
        "relation_type": "SUPPORTS",
        "confidence": 0.5,
    }
    client, calls = _client(
        {
            ("POST", "/relations"): relation,
            ("GET", "/relations"): [relation],
            ("DELETE", "/relations/55555555-5555-4555-8555-555555555555"): (204, ""),
        }
    )
    created = client.create_relation(
        workspace_id=MEMORY["workspace_id"],
        source_memory_id=MEMORY["id"],
        target_memory_id="66666666-6666-4666-8666-666666666666",
        relation_type="SUPPORTS",
        confidence=0.5,
    )
    assert isinstance(created, Relation)
    listed = client.list_relations(workspace_id=MEMORY["workspace_id"])
    assert len(listed) == 1
    assert client.delete_relation("55555555-5555-4555-8555-555555555555") is None
    assert json.loads(calls[0].content)["confidence"] == 0.5
    assert calls[1].url.params["workspace_id"] == MEMORY["workspace_id"]
    assert calls[2].method == "DELETE"


def test_session_checkpoint_paths_and_bodies():
    session = {
        "id": "77777777-7777-4777-8777-777777777777",
        "workspace_id": MEMORY["workspace_id"],
        "project_id": None,
        "agent_id": None,
        "status": "active",
        "objective": "objective",
        "started_at": "2027-01-01T00:00:00Z",
        "ended_at": None,
    }
    checkpoint = {
        "id": "88888888-8888-4888-8888-888888888888",
        "session_id": session["id"],
        "sequence_number": 0,
        "summary": "summary",
        "project_state": {"step": 1},
        "task_state": {"phase": "a"},
        "source_event_cursor": 10,
        "created_at": "2027-01-01T00:00:00Z",
    }
    client, calls = _client(
        {
            ("POST", "/sessions"): session,
            ("GET", "/sessions/77777777-7777-4777-8777-777777777777"): session,
            ("POST", "/sessions/77777777-7777-4777-8777-777777777777/checkpoints"): checkpoint,
            ("GET", "/sessions/77777777-7777-4777-8777-777777777777/checkpoints/latest"): checkpoint,
            ("POST", "/sessions/77777777-7777-4777-8777-777777777777/end"): session,
        }
    )
    sid = session["id"]
    started = client.start_session(workspace_id=MEMORY["workspace_id"], objective="objective")
    assert started.id == sid
    checkpoint_obj = client.create_checkpoint(
        sid,
        summary="summary",
        project_state={"step": 1},
        task_state={"phase": "a"},
        source_event_cursor=10,
    )
    assert isinstance(checkpoint_obj, Checkpoint)
    assert checkpoint_obj.source_event_cursor == 10
    assert client.latest_checkpoint(sid).id == checkpoint["id"]
    client.end_session(sid)
    assert json.loads(calls[1].content) == {
        "summary": "summary",
        "project_state": {"step": 1},
        "task_state": {"phase": "a"},
        "source_event_cursor": 10,
    }
    assert calls[2].url.path.endswith("/checkpoints/latest")


def test_context_and_sync_paths():
    package = {
        "id": "99999999-9999-4999-8999-999999999999",
        "workspace_id": MEMORY["workspace_id"],
        "session_id": None,
        "task_description": "task",
        "policy_version": "v1",
        "model": "v1",
        "compiler_version": "simple-v1",
        "token_budget": 1000,
        "token_count": 10,
        "manifest_hash": "abc",
    }
    item = {
        "memory_id": MEMORY["id"],
        "rank": 1,
        "relevance_score": 0.9,
        "inclusion_reason": "task_match",
        "critical": False,
    }
    outbox = {
        "id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        "event_id": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
        "workspace_id": MEMORY["workspace_id"],
        "sequence_number": 3,
        "event_type": "memory.created",
        "sync_status": "pending",
        "attempts": 0,
        "created_at": "2027-01-01T00:00:00Z",
    }
    client, calls = _client(
        {
            ("POST", "/context"): {"package": package, "items": [item], "budget_exceeded": False},
            ("GET", "/context"): [package],
            ("GET", "/context/99999999-9999-4999-8999-999999999999"): {
                "package": package,
                "items": [item],
                "budget_exceeded": False,
            },
            ("GET", "/sync/outbox"): [outbox],
            ("POST", "/sync/ack"): {
                "node_id": "00000000-0000-4000-8000-0000000000aa",
                "workspace_id": MEMORY["workspace_id"],
                "last_acknowledged_sequence": 3,
            },
        }
    )
    compiled = client.compile_context(
        workspace_id=MEMORY["workspace_id"],
        task_description="task",
        token_budget=1000,
        session_id="77777777-7777-4777-8777-777777777777",
    )
    assert compiled.package.id == package["id"]
    assert compiled.items[0].memory_id == MEMORY["id"]
    assert compiled.budget_exceeded is False
    assert len(client.list_context_packages(MEMORY["workspace_id"])) == 1
    assert client.get_context("99999999-9999-4999-8999-999999999999").package.id == package["id"]
    entries = client.list_sync_outbox(MEMORY["workspace_id"], after_seq=0, limit=50)
    assert entries[0].sequence_number == 3
    cursor = client.ack_sync("00000000-0000-4000-8000-0000000000aa", MEMORY["workspace_id"], 3)
    assert cursor.last_acknowledged_sequence == 3
    assert calls[0].url.path == "/context"
    assert json.loads(calls[0].content)["session_id"] == "77777777-7777-4777-8777-777777777777"
    assert calls[-2].url.params["after_seq"] == "0"
    assert calls[-1].method == "POST"


def test_api_error_maps_status_message_and_body():
    body = json.dumps({"error": "memory not found"})
    client, _ = _client(
        {("GET", "/memories/11111111-1111-4111-8111-111111111111"): (404, body)}
    )
    with pytest.raises(ApiError) as excinfo:
        client.get_memory("11111111-1111-4111-8111-111111111111")
    assert excinfo.value.status == 404
    assert excinfo.value.message == "memory not found"
    assert excinfo.value.body == body


def test_api_error_500_is_distinct_from_transport_error():
    client, _ = _client({("GET", "/memories"): (500, "internal boom")})
    with pytest.raises(ApiError) as excinfo:
        client.list_memories()
    assert excinfo.value.status == 500
    assert "internal boom" in (excinfo.value.body or "")


def test_malformed_json_success_is_transport_error():
    client, _ = _client({("GET", "/memories"): (200, "not json")})
    with pytest.raises(TransportError):
        client.list_memories()


def test_timeout_is_transport_error():
    client, _ = _client({("GET", "/memories"): httpx.TimeoutException("timed out")})
    with pytest.raises(TransportError):
        client.list_memories()


def test_configuration_validation():
    with pytest.raises(ConfigurationError):
        ContinuumClient(base_url="", token="t")
    with pytest.raises(ConfigurationError):
        ContinuumClient(base_url="http://api.test", token=None)
    with pytest.raises(ValueError):
        ContinuumClient("http://api.test", token="t", timeout=0)


def test_reads_environment_defaults(monkeypatch):
    monkeypatch.setenv("CONTINUUM_API_URL", "http://env.test")
    monkeypatch.setenv("CONTINUUM_API_TOKEN", "env-token")
    handler, calls = _handler({("GET", "/workspaces"): []})
    client = ContinuumClient(transport=httpx.MockTransport(handler))
    try:
        assert client.base_url == "http://env.test"
        client.list_workspaces()
        assert calls[0].headers["authorization"] == "Bearer env-token"
        assert calls[0].url.path == "/workspaces"
    finally:
        client.close()


def test_204_delete_returns_none():
    client, _ = _client(
        {("DELETE", "/relations/55555555-5555-4555-8555-555555555555"): (204, "")}
    )
    assert (
        client.delete_relation("55555555-5555-4555-8555-555555555555")
        is None
    )