"""Typed synchronous client for the Continuum memory plane.

The client is transport-only: it calls the admin REST API, maps responses to
typed objects, and normalizes errors. It does not decide lifecycle, policy, or
scope behavior, and it performs no automatic retries (create/ingest are
idempotent by natural key; callers may safely retry those).

Configuration:
    ContinuumClient(base_url, token, timeout=10.0)
or environment variables ``CONTINUUM_API_URL`` / ``CONTINUUM_API_TOKEN``.

``base_url`` is the API origin (for example
``https://continuum-platform.fly.dev``); no path prefix or trailing slash is
required. Tokens are sent as a bearer token and are never logged.
"""

from __future__ import annotations

import os
from typing import Any, Dict, List, Optional

import httpx

from .errors import ApiError, ConfigurationError, TransportError
from .models import (
    Checkpoint,
    CompileContextResult,
    ContextItem,
    ContextPackage,
    IngestResult,
    Memory,
    Relation,
    Session,
    SyncCursor,
    SyncOutboxEntry,
    Workspace,
)

API_VERSION = "v0.1"
DEFAULT_TIMEOUT = 10.0


def _error_message(response: httpx.Response) -> str:
    """Extract the API's ``error`` message, falling back to the body/status."""
    try:
        payload = response.json()
    except ValueError:
        text = response.text.strip()
        return text[:500] or f"HTTP {response.status_code}"
    if isinstance(payload, dict):
        for key in ("error", "detail", "message"):
            value = payload.get(key)
            if isinstance(value, str) and value:
                return value
    text = response.text.strip()
    return text[:500] or f"HTTP {response.status_code}"


class ContinuumClient:
    """Synchronous client for the Continuum memory plane.

    Args:
        base_url: API origin. Defaults to ``CONTINUUM_API_URL``.
        token: Bearer token. Defaults to ``CONTINUUM_API_TOKEN``.
        timeout: Default request timeout in seconds (default 10).
        transport: Optional httpx transport (test seam; e.g.
            ``httpx.MockTransport``).
    """

    def __init__(
        self,
        base_url: Optional[str] = None,
        token: Optional[str] = None,
        timeout: float = DEFAULT_TIMEOUT,
        *,
        transport: Optional[httpx.BaseTransport] = None,
    ) -> None:
        self.base_url = (base_url or os.environ.get("CONTINUUM_API_URL") or "").strip()
        self.token = token if token is not None else os.environ.get("CONTINUUM_API_TOKEN")
        if not self.base_url:
            raise ConfigurationError(
                "base_url is required (or set CONTINUUM_API_URL)"
            )
        if not self.token:
            raise ConfigurationError("token is required (or set CONTINUUM_API_TOKEN)")
        if timeout <= 0:
            raise ValueError("timeout must be a positive number of seconds")

        self._timeout = timeout
        self._http = httpx.Client(
            base_url=self.base_url.rstrip("/") + "/",
            timeout=timeout,
            headers={
                "Authorization": f"Bearer {self.token}",
                "Accept": "application/json",
            },
            transport=transport,
        )

    def close(self) -> None:
        self._http.close()

    def __enter__(self) -> "ContinuumClient":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def _request(
        self,
        method: str,
        path: str,
        body: Optional[Dict[str, Any]] = None,
        params: Optional[Dict[str, Any]] = None,
    ) -> Any:
        kwargs: Dict[str, Any] = {}
        if body is not None:
            kwargs["json"] = body
        if params:
            kwargs["params"] = params
        try:
            response = self._http.request(method, path, **kwargs)
        except httpx.TimeoutException as exc:
            raise TransportError(
                f"request timed out after {self._timeout:g}s: {method} {path}"
            ) from exc
        except httpx.HTTPError as exc:
            raise TransportError(f"transport failure: {method} {path}: {exc}") from exc

        if response.status_code >= 400:
            raise ApiError(
                response.status_code,
                _error_message(response),
                response.text or None,
            )
        if response.status_code == 204 or not response.content:
            return None
        try:
            return response.json()
        except ValueError as exc:
            raise TransportError(
                f"invalid JSON response from {method} {path}: {exc}"
            ) from exc

    # ------------------------------------------------------------------
    # Workspaces
    # ------------------------------------------------------------------
    def create_workspace(
        self,
        name: str,
        organization_id: Optional[str] = None,
        scope: Optional[str] = None,
    ) -> Workspace:
        """Create a workspace. Omit ``organization_id`` for a personal workspace."""
        body: Dict[str, Any] = {"name": name}
        if organization_id is not None:
            body["organization_id"] = organization_id
        if scope is not None:
            body["scope"] = scope
        return Workspace.from_dict(self._request("POST", "/workspaces", body))

    def list_workspaces(self) -> List[Workspace]:
        """List every workspace the caller's token can access."""
        data = self._request("GET", "/workspaces") or []
        return [Workspace.from_dict(item) for item in data]

    # ------------------------------------------------------------------
    # Memories
    # ------------------------------------------------------------------
    def create_memory(
        self,
        workspace_id: str,
        memory_type: str,
        title: str,
        content: str,
        project_id: Optional[str] = None,
    ) -> Memory:
        """Create a candidate memory. Duplicate natural keys return the
        existing memory (idempotent by natural key)."""
        body: Dict[str, Any] = {
            "workspace_id": workspace_id,
            "memory_type": memory_type,
            "title": title,
            "content": content,
        }
        if project_id is not None:
            body["project_id"] = project_id
        return Memory.from_dict(self._request("POST", "/memories", body))

    def ingest(
        self,
        workspace_id: str,
        memory_type: str,
        title: str,
        content: str,
        project_id: Optional[str] = None,
        source_ref: Optional[str] = None,
    ) -> IngestResult:
        """Idempotently ingest a memory by natural key.

        Returns ``idempotent=False`` when this call created the memory and
        ``True`` when an existing memory matched the natural key. The memory
        id is stable across retries.
        """
        body: Dict[str, Any] = {
            "workspace_id": workspace_id,
            "memory_type": memory_type,
            "title": title,
            "content": content,
        }
        if project_id is not None:
            body["project_id"] = project_id
        if source_ref is not None:
            body["source_ref"] = source_ref
        data = self._request("POST", "/ingest", body)
        return IngestResult(
            memory=Memory.from_dict(data["memory"]),
            idempotent=bool(data["idempotent"]),
            source_event_id=data.get("source_event_id"),
        )

    def get_memory(self, memory_id: str) -> Memory:
        return Memory.from_dict(self._request("GET", f"/memories/{memory_id}"))

    def list_memories(self) -> List[Memory]:
        """List every memory the caller's token can access.

        The API has no workspace filter or pagination in v0.1 and returns all
        memories in all accessible workspaces; filter client-side when a
        single workspace is needed.
        """
        data = self._request("GET", "/memories") or []
        return [Memory.from_dict(item) for item in data]

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    def accept_memory(self, memory_id: str) -> Memory:
        return Memory.from_dict(self._request("POST", f"/memories/{memory_id}/accept"))

    def verify_memory(
        self,
        memory_id: str,
        verified: bool = True,
        force: bool = False,
    ) -> Memory:
        """Verify (or unverify) a memory.

        Without evidence, ``force=True`` records an explicit manual verification;
        otherwise the API returns 409 when there is no evidence. The API decides
        whether verification meets its threshold.
        """
        return Memory.from_dict(
            self._request(
                "POST",
                f"/memories/{memory_id}/verify",
                {"verified": verified, "force": force},
            )
        )

    def activate_memory(self, memory_id: str) -> Memory:
        return Memory.from_dict(self._request("POST", f"/memories/{memory_id}/activate"))

    def supersede_memory(
        self,
        memory_id: str,
        superseded_by: str,
        reason: Optional[str] = None,
    ) -> Memory:
        body: Dict[str, Any] = {"superseded_by": superseded_by}
        if reason is not None:
            body["reason"] = reason
        return Memory.from_dict(
            self._request("POST", f"/memories/{memory_id}/supersede", body)
        )

    def contest_memory(self, memory_id: str, contested: bool) -> Memory:
        return Memory.from_dict(
            self._request(
                "POST",
                f"/memories/{memory_id}/contest",
                {"contested": contested},
            )
        )

    def archive_memory(self, memory_id: str) -> Memory:
        """Archive a memory. Requires the token's ``manage_orgs`` capability."""
        return Memory.from_dict(self._request("POST", f"/memories/{memory_id}/archive"))

    def merge_memory(self, memory_id: str, target_memory_id: str) -> Memory:
        """Merge ``memory_id`` into ``target_memory_id`` (admin-only).

        The source is deleted and the target is returned. Requires the token's
        ``manage_orgs`` capability.
        """
        return Memory.from_dict(
            self._request(
                "POST",
                f"/memories/{memory_id}/merge",
                {"target_memory_id": target_memory_id},
            )
        )

    # ------------------------------------------------------------------
    # Relations
    # ------------------------------------------------------------------
    def create_relation(
        self,
        workspace_id: str,
        source_memory_id: str,
        target_memory_id: str,
        relation_type: str,
        confidence: Optional[float] = None,
    ) -> Relation:
        """Create a relation (idempotent for the same triple/type)."""
        body: Dict[str, Any] = {
            "workspace_id": workspace_id,
            "source_memory_id": source_memory_id,
            "target_memory_id": target_memory_id,
            "relation_type": relation_type,
        }
        if confidence is not None:
            body["confidence"] = confidence
        return Relation.from_dict(self._request("POST", "/relations", body))

    def list_relations(self, workspace_id: Optional[str] = None) -> List[Relation]:
        """List relations, optionally scoped to a workspace."""
        params: Dict[str, Any] = {}
        if workspace_id is not None:
            params["workspace_id"] = workspace_id
        data = self._request("GET", "/relations", params=params) or []
        return [Relation.from_dict(item) for item in data]

    def delete_relation(self, relation_id: str) -> None:
        self._request("DELETE", f"/relations/{relation_id}")

    # ------------------------------------------------------------------
    # Sessions / checkpoints
    # ------------------------------------------------------------------
    def start_session(
        self,
        workspace_id: str,
        objective: Optional[str] = None,
        project_id: Optional[str] = None,
        agent_id: Optional[str] = None,
        external_session_id: Optional[str] = None,
    ) -> Session:
        body: Dict[str, Any] = {"workspace_id": workspace_id}
        for key, value in (
            ("objective", objective),
            ("project_id", project_id),
            ("agent_id", agent_id),
            ("external_session_id", external_session_id),
        ):
            if value is not None:
                body[key] = value
        return Session.from_dict(self._request("POST", "/sessions", body))

    def get_session(self, session_id: str) -> Session:
        return Session.from_dict(self._request("GET", f"/sessions/{session_id}"))

    def end_session(self, session_id: str) -> Session:
        return Session.from_dict(self._request("POST", f"/sessions/{session_id}/end"))

    def create_checkpoint(
        self,
        session_id: str,
        summary: Optional[str] = None,
        project_state: Optional[Dict[str, Any]] = None,
        task_state: Optional[Dict[str, Any]] = None,
        context_package_id: Optional[str] = None,
        source_event_cursor: Optional[int] = None,
    ) -> Checkpoint:
        """Create a resume checkpoint.

        ``source_event_cursor`` is the API's integer cursor (not the Rust/MCP
        helper's legacy string field). The API embeds ``context_package_id``
        into the stored project state when provided.
        """
        body: Dict[str, Any] = {}
        if summary is not None:
            body["summary"] = summary
        if project_state is not None:
            body["project_state"] = project_state
        if task_state is not None:
            body["task_state"] = task_state
        if context_package_id is not None:
            body["context_package_id"] = context_package_id
        if source_event_cursor is not None:
            body["source_event_cursor"] = source_event_cursor
        return Checkpoint.from_dict(
            self._request("POST", f"/sessions/{session_id}/checkpoints", body)
        )

    def latest_checkpoint(self, session_id: str) -> Checkpoint:
        return Checkpoint.from_dict(
            self._request("GET", f"/sessions/{session_id}/checkpoints/latest")
        )

    # ------------------------------------------------------------------
    # Context
    # ------------------------------------------------------------------
    def compile_context(
        self,
        workspace_id: str,
        task_description: str,
        token_budget: int,
        model: Optional[str] = None,
        policy_version: Optional[str] = None,
        compiler_version: Optional[str] = None,
        session_id: Optional[str] = None,
    ) -> CompileContextResult:
        body: Dict[str, Any] = {
            "workspace_id": workspace_id,
            "task_description": task_description,
            "token_budget": token_budget,
        }
        for key, value in (
            ("model", model),
            ("policy_version", policy_version),
            ("compiler_version", compiler_version),
            ("session_id", session_id),
        ):
            if value is not None:
                body[key] = value
        data = self._request("POST", "/context", body)
        return CompileContextResult(
            package=ContextPackage.from_dict(data["package"]),
            items=[
                ContextItem.from_dict(item) for item in data.get("items", [])
            ],
            budget_exceeded=bool(data.get("budget_exceeded", False)),
        )

    def list_context_packages(
        self, workspace_id: str, limit: int = 50
    ) -> List[ContextPackage]:
        data = self._request(
            "GET",
            "/context",
            params={"workspace_id": workspace_id, "limit": limit},
        ) or []
        return [ContextPackage.from_dict(item) for item in data]

    def get_context(self, package_id: str) -> CompileContextResult:
        data = self._request("GET", f"/context/{package_id}")
        return CompileContextResult(
            package=ContextPackage.from_dict(data["package"]),
            items=[
                ContextItem.from_dict(item) for item in data.get("items", [])
            ],
            budget_exceeded=bool(data.get("budget_exceeded", False)),
        )

    # ------------------------------------------------------------------
    # Sync
    # ------------------------------------------------------------------
    def list_sync_outbox(
        self,
        workspace_id: str,
        after_seq: Optional[int] = None,
        limit: int = 100,
    ) -> List[SyncOutboxEntry]:
        params: Dict[str, Any] = {"workspace_id": workspace_id, "limit": limit}
        if after_seq is not None:
            params["after_seq"] = after_seq
        data = self._request("GET", "/sync/outbox", params=params) or []
        return [SyncOutboxEntry.from_dict(item) for item in data]

    def ack_sync(
        self,
        node_id: str,
        workspace_id: str,
        sequence_number: int,
    ) -> SyncCursor:
        data = self._request(
            "POST",
            "/sync/ack",
            {
                "node_id": node_id,
                "workspace_id": workspace_id,
                "sequence_number": sequence_number,
            },
        )
        return SyncCursor.from_dict(data)