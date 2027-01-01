export type MemoryLifecycleStatus =
  | "candidate"
  | "accepted"
  | "verified"
  | "unverified"
  | "active"
  | "contested"
  | "superseded"
  | "archived";

export interface Memory {
  id: string;
  workspace_id: string;
  project_id: string | null;
  memory_type: string;
  title: string;
  content: string;
  lifecycle_status: MemoryLifecycleStatus;
  verification_status: string;
  authority: string;
  critical: boolean;
  critical_review_at: string | null;
  critical_expires_at: string | null;
  created_at: string;
}

export interface Workspace {
  id: string;
  name: string;
  scope: string;
  created_at: string;
  organization_id?: string | null;
}

export interface Relation {
  id: string;
  workspace_id: string;
  source_memory_id: string;
  target_memory_id: string;
  relation_type: string;
  confidence?: number | null;
  graph_warnings?: unknown;
}

export interface Session {
  id: string;
  workspace_id: string;
  status: string;
  started_at: string;
  objective?: string | null;
  project_id?: string | null;
  agent_id?: string | null;
  ended_at?: string | null;
}

export interface Checkpoint {
  id: string;
  session_id: string;
  sequence_number: number;
  summary?: string | null;
  project_state: Record<string, unknown>;
  task_state: Record<string, unknown>;
  source_event_cursor?: number | null;
  created_at?: string;
}

export interface ItemProvenance {
  authority: string;
  title: string;
  critical_promoted_at?: string | null;
  critical_review_at?: string | null;
  critical_expires_at?: string | null;
  critical_reason?: string | null;
}

export interface ContextItem {
  memory_id: string;
  rank: number;
  inclusion_reason: string;
  relevance_score?: number | null;
  critical: boolean;
  provenance?: ItemProvenance | null;
}

export interface ContextPackage {
  id: string;
  workspace_id: string;
  session_id?: string | null;
  task_description: string;
  policy_version: string;
  model: string;
  compiler_version: string;
  token_budget: number;
  token_count: number;
  manifest_hash?: string | null;
  item_count?: number;
}

export interface CompileContextResult {
  package: ContextPackage;
  items: ContextItem[];
  budget_exceeded: boolean;
}

export interface SyncOutboxEntry {
  id: string;
  event_id: string;
  workspace_id: string;
  sequence_number: number;
  event_type: string;
  sync_status: string;
  attempts: number;
  created_at: string;
}

export interface SyncCursor {
  node_id: string;
  workspace_id: string;
  last_acknowledged_sequence: number;
}

export interface IngestResult {
  memory: Memory;
  idempotent: boolean;
  source_event_id?: string | null;
}