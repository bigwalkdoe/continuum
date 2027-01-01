package continuum

import "encoding/json"

// Memory is a stored memory in the memory plane. JSON tags match the admin API.
type Memory struct {
	ID                 string  `json:"id"`
	WorkspaceID        string  `json:"workspace_id"`
	ProjectID          *string `json:"project_id"`
	MemoryType         string  `json:"memory_type"`
	Title              string  `json:"title"`
	Content            string  `json:"content"`
	LifecycleStatus    string  `json:"lifecycle_status"`
	VerificationStatus string  `json:"verification_status"`
	Authority          string  `json:"authority"`
	Critical           bool    `json:"critical"`
	CriticalReviewAt   *string `json:"critical_review_at"`
	CriticalExpiresAt  *string `json:"critical_expires_at"`
	CreatedAt          string  `json:"created_at"`
}

// Workspace is a memory workspace.
type Workspace struct {
	ID             string  `json:"id"`
	Name           string  `json:"name"`
	Scope          string  `json:"scope"`
	OrganizationID *string `json:"organization_id"`
	CreatedAt      string  `json:"created_at"`
}

// Relation is a directed graph edge between two memories.
type Relation struct {
	ID             string          `json:"id"`
	WorkspaceID    string          `json:"workspace_id"`
	SourceMemoryID string          `json:"source_memory_id"`
	TargetMemoryID string          `json:"target_memory_id"`
	RelationType   string          `json:"relation_type"`
	Confidence     *float64        `json:"confidence"`
	GraphWarnings  json.RawMessage `json:"graph_warnings,omitempty"`
}

// Session is an agent execution session.
type Session struct {
	ID          string  `json:"id"`
	WorkspaceID string  `json:"workspace_id"`
	Status      string  `json:"status"`
	StartedAt   string  `json:"started_at"`
	Objective   *string `json:"objective"`
	ProjectID   *string `json:"project_id"`
	AgentID     *string `json:"agent_id"`
	EndedAt     *string `json:"ended_at"`
}

// Checkpoint is a resumable point in a session. ProjectState/TaskState are
// arbitrary JSON objects, matching the API.
type Checkpoint struct {
	ID                string         `json:"id"`
	SessionID         string         `json:"session_id"`
	SequenceNumber    int64          `json:"sequence_number"`
	Summary           *string        `json:"summary"`
	ProjectState      map[string]any `json:"project_state"`
	TaskState         map[string]any `json:"task_state"`
	SourceEventCursor *int64         `json:"source_event_cursor"`
	CreatedAt         string         `json:"created_at"`
}

// ItemProvenance describes why a memory was included in a context package.
type ItemProvenance struct {
	Authority          string  `json:"authority"`
	Title              string  `json:"title"`
	CriticalPromotedAt *string `json:"critical_promoted_at"`
	CriticalReviewAt   *string `json:"critical_review_at"`
	CriticalExpiresAt  *string `json:"critical_expires_at"`
	CriticalReason     *string `json:"critical_reason"`
}

// ContextItem is one ranked memory in a compiled context package.
type ContextItem struct {
	MemoryID        string          `json:"memory_id"`
	Rank            int64           `json:"rank"`
	InclusionReason string          `json:"inclusion_reason"`
	RelevanceScore  *float64        `json:"relevance_score"`
	Critical        bool            `json:"critical"`
	Provenance      *ItemProvenance `json:"provenance"`
}

// ContextPackage is a compiled context package. List responses return
// summaries (ItemCount/ManifestHash may be null); Compile/Get return the full
// package plus items.
type ContextPackage struct {
	ID              string  `json:"id"`
	WorkspaceID     string  `json:"workspace_id"`
	SessionID       *string `json:"session_id"`
	TaskDescription string  `json:"task_description"`
	PolicyVersion   string  `json:"policy_version"`
	Model           string  `json:"model"`
	CompilerVersion string  `json:"compiler_version"`
	TokenBudget     int64   `json:"token_budget"`
	TokenCount      int64   `json:"token_count"`
	ManifestHash    *string `json:"manifest_hash"`
	ItemCount       *int64  `json:"item_count"`
}

// CompileContextResult is the result of compiling context: the package, its
// ranked items, and whether the token budget was exceeded.
type CompileContextResult struct {
	Package        ContextPackage `json:"package"`
	Items          []ContextItem  `json:"items"`
	BudgetExceeded bool           `json:"budget_exceeded"`
}

// SyncOutboxEntry is an event awaiting acknowledgment by a node.
type SyncOutboxEntry struct {
	ID             string `json:"id"`
	EventID        string `json:"event_id"`
	WorkspaceID    string `json:"workspace_id"`
	SequenceNumber int64  `json:"sequence_number"`
	EventType      string `json:"event_type"`
	SyncStatus     string `json:"sync_status"`
	Attempts       int64  `json:"attempts"`
	CreatedAt      string `json:"created_at"`
}

// SyncCursor is the acknowledged high-water mark for a node/workspace.
type SyncCursor struct {
	NodeID                   string `json:"node_id"`
	WorkspaceID              string `json:"workspace_id"`
	LastAcknowledgedSequence int64  `json:"last_acknowledged_sequence"`
}

// IngestResult is the result of ingesting by natural key.
type IngestResult struct {
	Memory        Memory  `json:"memory"`
	Idempotent    bool    `json:"idempotent"`
	SourceEventID *string `json:"source_event_id"`
}

// CreateWorkspaceInput is the body for POST /workspaces.
type CreateWorkspaceInput struct {
	Name           string  `json:"name"`
	OrganizationID *string `json:"organization_id,omitempty"`
	Scope          *string `json:"scope,omitempty"`
}

// CreateMemoryInput is the body for POST /memories.
type CreateMemoryInput struct {
	WorkspaceID string  `json:"workspace_id"`
	MemoryType  string  `json:"memory_type"`
	Title       string  `json:"title"`
	Content     string  `json:"content"`
	ProjectID   *string `json:"project_id,omitempty"`
}

// IngestInput is the body for POST /ingest (create fields plus optional
// source_ref for natural-key idempotency).
type IngestInput struct {
	CreateMemoryInput
	SourceRef *string `json:"source_ref,omitempty"`
}

// VerifyMemoryInput carries the memory ID in the path and the verify flags in
// the body.
type VerifyMemoryInput struct {
	MemoryID string `json:"-"`
	Verified bool   `json:"verified"`
	Force    bool   `json:"force"`
}

// SupersedeMemoryInput carries the target memory in the path and the replacement
// plus optional reason in the body.
type SupersedeMemoryInput struct {
	MemoryID       string  `json:"-"`
	SupersededByID string  `json:"superseded_by"`
	Reason         *string `json:"reason,omitempty"`
}

// ContestMemoryInput carries the memory ID in the path and the contested flag
// in the body.
type ContestMemoryInput struct {
	MemoryID  string `json:"-"`
	Contested bool   `json:"contested"`
}

// MergeMemoryInput carries the source memory in the path and the target in the
// body.
type MergeMemoryInput struct {
	MemoryID       string `json:"-"`
	TargetMemoryID string `json:"target_memory_id"`
}

// CreateRelationInput is the body for POST /relations.
type CreateRelationInput struct {
	WorkspaceID    string   `json:"workspace_id"`
	SourceMemoryID string   `json:"source_memory_id"`
	TargetMemoryID string   `json:"target_memory_id"`
	RelationType   string   `json:"relation_type"`
	Confidence     *float64 `json:"confidence,omitempty"`
}

// StartSessionInput is the body for POST /sessions.
type StartSessionInput struct {
	WorkspaceID       string  `json:"workspace_id"`
	Objective         *string `json:"objective,omitempty"`
	ProjectID         *string `json:"project_id,omitempty"`
	AgentID           *string `json:"agent_id,omitempty"`
	ExternalSessionID *string `json:"external_session_id,omitempty"`
}

// CreateCheckpointInput carries the session ID in the path and the checkpoint
// fields in the body.
type CreateCheckpointInput struct {
	SessionID         string         `json:"-"`
	Summary           *string        `json:"summary,omitempty"`
	ProjectState      map[string]any `json:"project_state,omitempty"`
	TaskState         map[string]any `json:"task_state,omitempty"`
	ContextPackageID  *string        `json:"context_package_id,omitempty"`
	SourceEventCursor *int64         `json:"source_event_cursor,omitempty"`
}

// CompileContextInput is the body for POST /context.
type CompileContextInput struct {
	WorkspaceID     string  `json:"workspace_id"`
	TaskDescription string  `json:"task_description"`
	TokenBudget     int64   `json:"token_budget"`
	Model           *string `json:"model,omitempty"`
	PolicyVersion   *string `json:"policy_version,omitempty"`
	CompilerVersion *string `json:"compiler_version,omitempty"`
	SessionID       *string `json:"session_id,omitempty"`
}

// AckSyncInput is the body for POST /sync/ack.
type AckSyncInput struct {
	NodeID         string `json:"node_id"`
	WorkspaceID    string `json:"workspace_id"`
	SequenceNumber int64  `json:"sequence_number"`
}
