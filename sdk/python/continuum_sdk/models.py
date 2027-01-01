"""Typed domain objects returned by the Continuum Python SDK.

All parsers are tolerant of optional/null fields and never raise on a missing
optional key; required keys raise ``KeyError`` so a server contract violation
is visible rather than silently defaulted.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass
class Memory:
    id: str
    workspace_id: str
    memory_type: str
    title: str
    content: str
    lifecycle_status: str
    verification_status: str
    authority: str
    created_at: Optional[str] = None
    project_id: Optional[str] = None
    critical: bool = False
    critical_review_at: Optional[str] = None
    critical_expires_at: Optional[str] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Memory":
        return cls(
            id=data["id"],
            workspace_id=data["workspace_id"],
            memory_type=data["memory_type"],
            title=data["title"],
            content=data["content"],
            lifecycle_status=data["lifecycle_status"],
            verification_status=data.get("verification_status", "unverified"),
            authority=data.get("authority", ""),
            created_at=data.get("created_at"),
            project_id=data.get("project_id"),
            critical=bool(data.get("critical", False)),
            critical_review_at=data.get("critical_review_at"),
            critical_expires_at=data.get("critical_expires_at"),
        )


@dataclass
class Workspace:
    id: str
    name: str
    scope: str
    created_at: Optional[str] = None
    organization_id: Optional[str] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Workspace":
        return cls(
            id=data["id"],
            name=data["name"],
            scope=data.get("scope", "personal"),
            created_at=data.get("created_at"),
            organization_id=data.get("organization_id"),
        )


@dataclass
class Relation:
    id: str
    workspace_id: str
    source_memory_id: str
    target_memory_id: str
    relation_type: str
    confidence: Optional[float] = None
    graph_warnings: Optional[Any] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Relation":
        return cls(
            id=data["id"],
            workspace_id=data["workspace_id"],
            source_memory_id=data["source_memory_id"],
            target_memory_id=data["target_memory_id"],
            relation_type=data["relation_type"],
            confidence=data.get("confidence"),
            graph_warnings=data.get("graph_warnings"),
        )


@dataclass
class Session:
    id: str
    workspace_id: str
    status: str
    started_at: str
    objective: Optional[str] = None
    project_id: Optional[str] = None
    agent_id: Optional[str] = None
    ended_at: Optional[str] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Session":
        return cls(
            id=data["id"],
            workspace_id=data["workspace_id"],
            status=data["status"],
            started_at=data["started_at"],
            objective=data.get("objective"),
            project_id=data.get("project_id"),
            agent_id=data.get("agent_id"),
            ended_at=data.get("ended_at"),
        )


@dataclass
class Checkpoint:
    id: str
    session_id: str
    sequence_number: int
    project_state: Dict[str, Any] = field(default_factory=dict)
    task_state: Dict[str, Any] = field(default_factory=dict)
    summary: Optional[str] = None
    source_event_cursor: Optional[int] = None
    created_at: Optional[str] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Checkpoint":
        return cls(
            id=data["id"],
            session_id=data["session_id"],
            sequence_number=data["sequence_number"],
            summary=data.get("summary"),
            project_state=data.get("project_state") or {},
            task_state=data.get("task_state") or {},
            source_event_cursor=data.get("source_event_cursor"),
            created_at=data.get("created_at"),
        )


@dataclass
class ItemProvenance:
    authority: str
    title: str
    critical_promoted_at: Optional[str] = None
    critical_review_at: Optional[str] = None
    critical_expires_at: Optional[str] = None
    critical_reason: Optional[str] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "ItemProvenance":
        return cls(
            authority=data.get("authority", ""),
            title=data.get("title", ""),
            critical_promoted_at=data.get("critical_promoted_at"),
            critical_review_at=data.get("critical_review_at"),
            critical_expires_at=data.get("critical_expires_at"),
            critical_reason=data.get("critical_reason"),
        )


@dataclass
class ContextItem:
    memory_id: str
    rank: int
    inclusion_reason: str
    relevance_score: Optional[float] = None
    critical: bool = False
    provenance: Optional[ItemProvenance] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "ContextItem":
        provenance = data.get("provenance")
        return cls(
            memory_id=data["memory_id"],
            rank=data["rank"],
            inclusion_reason=data["inclusion_reason"],
            relevance_score=data.get("relevance_score"),
            critical=bool(data.get("critical", False)),
            provenance=ItemProvenance.from_dict(provenance) if provenance else None,
        )


@dataclass
class ContextPackage:
    id: str
    workspace_id: str
    task_description: str
    policy_version: str
    model: str
    compiler_version: str
    token_budget: int
    token_count: int
    session_id: Optional[str] = None
    item_count: Optional[int] = None
    manifest_hash: Optional[str] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "ContextPackage":
        return cls(
            id=data["id"],
            workspace_id=data["workspace_id"],
            task_description=data["task_description"],
            policy_version=data["policy_version"],
            model=data["model"],
            compiler_version=data["compiler_version"],
            token_budget=data["token_budget"],
            token_count=data["token_count"],
            session_id=data.get("session_id"),
            item_count=data.get("item_count"),
            manifest_hash=data.get("manifest_hash"),
        )


@dataclass
class CompileContextResult:
    package: ContextPackage
    items: List[ContextItem]
    budget_exceeded: bool = False


@dataclass
class SyncOutboxEntry:
    id: str
    event_id: str
    workspace_id: str
    sequence_number: int
    event_type: str
    sync_status: str
    attempts: int
    created_at: Optional[str] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "SyncOutboxEntry":
        return cls(
            id=data["id"],
            event_id=data["event_id"],
            workspace_id=data["workspace_id"],
            sequence_number=data["sequence_number"],
            event_type=data["event_type"],
            sync_status=data["sync_status"],
            attempts=data.get("attempts", 0),
            created_at=data.get("created_at"),
        )


@dataclass
class SyncCursor:
    node_id: str
    workspace_id: str
    last_acknowledged_sequence: int

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "SyncCursor":
        return cls(
            node_id=data["node_id"],
            workspace_id=data["workspace_id"],
            last_acknowledged_sequence=data["last_acknowledged_sequence"],
        )


@dataclass
class IngestResult:
    memory: Memory
    idempotent: bool
    source_event_id: Optional[str] = None