import {
  ApiError,
  ConfigurationError,
  TransportError,
} from "./errors.js";
import type {
  Checkpoint,
  CompileContextResult,
  ContextPackage,
  IngestResult,
  Memory,
  Relation,
  Session,
  SyncCursor,
  SyncOutboxEntry,
  Workspace,
} from "./types.js";

export const API_VERSION = "v0.1";

export interface ContinuumClientConfig {
  baseUrl?: string;
  token?: string;
  /** Timeout in milliseconds. Defaults to 10_000. */
  timeout?: number;
  /** Test seam; defaults to globalThis.fetch. */
  fetch?: typeof fetch;
}

export interface CreateWorkspaceInput {
  name: string;
  organizationId?: string | null;
  scope?: string | null;
}

export interface CreateMemoryInput {
  workspaceId: string;
  memoryType: string;
  title: string;
  content: string;
  projectId?: string | null;
}

export interface IngestInput extends CreateMemoryInput {
  sourceRef?: string | null;
}

export interface VerifyMemoryInput {
  memoryId: string;
  verified?: boolean;
  force?: boolean;
}

export interface SupersedeMemoryInput {
  memoryId: string;
  supersededById: string;
  reason?: string | null;
}

export interface ContestMemoryInput {
  memoryId: string;
  contested: boolean;
}

export interface MergeMemoryInput {
  memoryId: string;
  targetMemoryId: string;
}

export interface CreateRelationInput {
  workspaceId: string;
  sourceMemoryId: string;
  targetMemoryId: string;
  relationType: string;
  confidence?: number | null;
}

export interface ListRelationsInput {
  workspaceId?: string | null;
}

export interface StartSessionInput {
  workspaceId: string;
  objective?: string | null;
  projectId?: string | null;
  agentId?: string | null;
  externalSessionId?: string | null;
}

export interface CreateCheckpointInput {
  sessionId: string;
  summary?: string | null;
  projectState?: Record<string, unknown> | null;
  taskState?: Record<string, unknown> | null;
  contextPackageId?: string | null;
  sourceEventCursor?: number | null;
}

export interface CompileContextInput {
  workspaceId: string;
  taskDescription: string;
  tokenBudget: number;
  model?: string | null;
  policyVersion?: string | null;
  compilerVersion?: string | null;
  sessionId?: string | null;
}

export interface ListContextPackagesInput {
  workspaceId: string;
  limit?: number;
}

export interface GetContextInput {
  packageId: string;
}

export interface ListSyncOutboxInput {
  workspaceId: string;
  afterSeq?: number | null;
  limit?: number;
}

export interface AckSyncInput {
  nodeId: string;
  workspaceId: string;
  sequenceNumber: number;
}

export class ContinuumClient {
  readonly baseUrl: string;
  readonly token: string;
  readonly timeout: number;
  private readonly fetchImpl: typeof fetch;

  constructor(config: ContinuumClientConfig = {}) {
    const baseUrl = (config.baseUrl ?? process.env.CONTINUUM_API_URL ?? "").trim();
    const token = config.token ?? process.env.CONTINUUM_API_TOKEN;
    if (!baseUrl) {
      throw new ConfigurationError(
        "baseUrl is required (or set CONTINUUM_API_URL)",
      );
    }
    if (!token) {
      throw new ConfigurationError(
        "token is required (or set CONTINUUM_API_TOKEN)",
      );
    }
    const timeout = config.timeout ?? 10_000;
    if (!Number.isFinite(timeout) || timeout <= 0) {
      throw new ConfigurationError(
        "timeout must be a positive number of milliseconds",
      );
    }

    this.baseUrl = baseUrl.replace(/\/+$/, "");
    this.token = token;
    this.timeout = timeout;
    this.fetchImpl = config.fetch ?? globalThis.fetch;
  }

  private async request<T>(
    method: string,
    path: string,
    body?: unknown,
    params?: Record<string, string | number>,
  ): Promise<T> {
    const url = new URL(path, `${this.baseUrl}/`);
    if (params) {
      for (const [key, value] of Object.entries(params)) {
        if (value === undefined || value === null) continue;
        url.searchParams.set(key, String(value));
      }
    }

    const headers: Record<string, string> = {
      Accept: "application/json",
      Authorization: `Bearer ${this.token}`,
    };
    if (body !== undefined) headers["Content-Type"] = "application/json";

    let response: Response;
    try {
      response = await this.fetchImpl(url, {
        method,
        headers,
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(this.timeout),
      });
    } catch (error) {
      if (error instanceof Error && error.name === "AbortError") {
        throw new TransportError(
          `request timed out after ${this.timeout}ms: ${method} ${path}`,
          error,
        );
      }
      throw new TransportError(
        `transport failure: ${method} ${path}: ${String(error)}`,
        error,
      );
    }

    if (!response.ok) {
      const text = await response.text();
      let message = text.slice(0, 500) || `HTTP ${response.status}`;
      try {
        const parsed = JSON.parse(text) as { error?: unknown };
        if (typeof parsed.error === "string" && parsed.error.length > 0) {
          message = parsed.error;
        }
      } catch {
        // Non-JSON error bodies are used verbatim (truncated above).
      }
      throw new ApiError(response.status, message, text);
    }

    if (response.status === 204) return undefined as T;
    const text = await response.text();
    if (text.length === 0) return undefined as T;
    try {
      return JSON.parse(text) as T;
    } catch (error) {
      throw new TransportError(
        `invalid JSON response from ${method} ${path}: ${String(error)}`,
        error,
      );
    }
  }

  // ------------------------------------------------------------------
  // Workspaces
  // ------------------------------------------------------------------
  async createWorkspace(input: CreateWorkspaceInput): Promise<Workspace> {
    const body: Record<string, unknown> = { name: input.name };
    if (input.organizationId != null) body.organization_id = input.organizationId;
    if (input.scope != null) body.scope = input.scope;
    return this.request<Workspace>("POST", "/workspaces", body);
  }

  async listWorkspaces(): Promise<Workspace[]> {
    return this.request<Workspace[]>("GET", "/workspaces");
  }

  // ------------------------------------------------------------------
  // Memories
  // ------------------------------------------------------------------
  async createMemory(input: CreateMemoryInput): Promise<Memory> {
    return this.request<Memory>("POST", "/memories", this.memoryBody(input));
  }

  async ingest(input: IngestInput): Promise<IngestResult> {
    return this.request<IngestResult>("POST", "/ingest", this.ingestBody(input));
  }

  private memoryBody(input: CreateMemoryInput): Record<string, unknown> {
    const body: Record<string, unknown> = {
      workspace_id: input.workspaceId,
      memory_type: input.memoryType,
      title: input.title,
      content: input.content,
    };
    if (input.projectId != null) body.project_id = input.projectId;
    return body;
  }

  private ingestBody(input: IngestInput): Record<string, unknown> {
    const body = this.memoryBody(input);
    if (input.sourceRef != null) body.source_ref = input.sourceRef;
    return body;
  }

  async getMemory(memoryId: string): Promise<Memory> {
    return this.request<Memory>("GET", `/memories/${memoryId}`);
  }

  /** List every memory the token can access (no workspace filter/pagination). */
  async listMemories(): Promise<Memory[]> {
    return this.request<Memory[]>("GET", "/memories");
  }

  // ------------------------------------------------------------------
  // Lifecycle
  // ------------------------------------------------------------------
  async acceptMemory(memoryId: string): Promise<Memory> {
    return this.request<Memory>("POST", `/memories/${memoryId}/accept`);
  }

  async verifyMemory(input: VerifyMemoryInput): Promise<Memory> {
    return this.request<Memory>("POST", `/memories/${input.memoryId}/verify`, {
      verified: input.verified ?? true,
      force: input.force ?? false,
    });
  }

  async activateMemory(memoryId: string): Promise<Memory> {
    return this.request<Memory>("POST", `/memories/${memoryId}/activate`);
  }

  async supersedeMemory(input: SupersedeMemoryInput): Promise<Memory> {
    const body: Record<string, unknown> = {
      superseded_by: input.supersededById,
    };
    if (input.reason != null) body.reason = input.reason;
    return this.request<Memory>(
      "POST",
      `/memories/${input.memoryId}/supersede`,
      body,
    );
  }

  async contestMemory(input: ContestMemoryInput): Promise<Memory> {
    return this.request<Memory>("POST", `/memories/${input.memoryId}/contest`, {
      contested: input.contested,
    });
  }

  async archiveMemory(memoryId: string): Promise<Memory> {
    return this.request<Memory>("POST", `/memories/${memoryId}/archive`);
  }

  async mergeMemory(input: MergeMemoryInput): Promise<Memory> {
    return this.request<Memory>("POST", `/memories/${input.memoryId}/merge`, {
      target_memory_id: input.targetMemoryId,
    });
  }

  // ------------------------------------------------------------------
  // Relations
  // ------------------------------------------------------------------
  async createRelation(input: CreateRelationInput): Promise<Relation> {
    const body: Record<string, unknown> = {
      workspace_id: input.workspaceId,
      source_memory_id: input.sourceMemoryId,
      target_memory_id: input.targetMemoryId,
      relation_type: input.relationType,
    };
    if (input.confidence != null) body.confidence = input.confidence;
    return this.request<Relation>("POST", "/relations", body);
  }

  async listRelations(input: ListRelationsInput = {}): Promise<Relation[]> {
    const params =
      input.workspaceId == null
        ? undefined
        : { workspace_id: input.workspaceId };
    return this.request<Relation[]>("GET", "/relations", undefined, params);
  }

  async deleteRelation(input: { relationId: string }): Promise<void> {
    return this.request<void>("DELETE", `/relations/${input.relationId}`);
  }

  // ------------------------------------------------------------------
  // Sessions / checkpoints
  // ------------------------------------------------------------------
  async startSession(input: StartSessionInput): Promise<Session> {
    const body: Record<string, unknown> = { workspace_id: input.workspaceId };
    if (input.objective != null) body.objective = input.objective;
    if (input.projectId != null) body.project_id = input.projectId;
    if (input.agentId != null) body.agent_id = input.agentId;
    if (input.externalSessionId != null) {
      body.external_session_id = input.externalSessionId;
    }
    return this.request<Session>("POST", "/sessions", body);
  }

  async getSession(input: { sessionId: string }): Promise<Session> {
    return this.request<Session>("GET", `/sessions/${input.sessionId}`);
  }

  async endSession(input: { sessionId: string }): Promise<Session> {
    return this.request<Session>("POST", `/sessions/${input.sessionId}/end`);
  }

  async createCheckpoint(input: CreateCheckpointInput): Promise<Checkpoint> {
    const body: Record<string, unknown> = {};
    if (input.summary != null) body.summary = input.summary;
    if (input.projectState != null) body.project_state = input.projectState;
    if (input.taskState != null) body.task_state = input.taskState;
    if (input.contextPackageId != null) {
      body.context_package_id = input.contextPackageId;
    }
    if (input.sourceEventCursor != null) {
      body.source_event_cursor = input.sourceEventCursor;
    }
    return this.request<Checkpoint>(
      "POST",
      `/sessions/${input.sessionId}/checkpoints`,
      body,
    );
  }

  async latestCheckpoint(input: { sessionId: string }): Promise<Checkpoint> {
    return this.request<Checkpoint>(
      "GET",
      `/sessions/${input.sessionId}/checkpoints/latest`,
    );
  }

  // ------------------------------------------------------------------
  // Context
  // ------------------------------------------------------------------
  async compileContext(input: CompileContextInput): Promise<CompileContextResult> {
    const body: Record<string, unknown> = {
      workspace_id: input.workspaceId,
      task_description: input.taskDescription,
      token_budget: input.tokenBudget,
    };
    if (input.model != null) body.model = input.model;
    if (input.policyVersion != null) body.policy_version = input.policyVersion;
    if (input.compilerVersion != null) body.compiler_version = input.compilerVersion;
    if (input.sessionId != null) body.session_id = input.sessionId;
    return this.request<CompileContextResult>("POST", "/context", body);
  }

  async listContextPackages(
    input: ListContextPackagesInput,
  ): Promise<ContextPackage[]> {
    return this.request<ContextPackage[]>("GET", "/context", undefined, {
      workspace_id: input.workspaceId,
      limit: input.limit ?? 50,
    });
  }

  async getContext(input: GetContextInput): Promise<CompileContextResult> {
    return this.request<CompileContextResult>("GET", `/context/${input.packageId}`);
  }

  // ------------------------------------------------------------------
  // Sync
  // ------------------------------------------------------------------
  async listSyncOutbox(input: ListSyncOutboxInput): Promise<SyncOutboxEntry[]> {
    const params: Record<string, string | number> = {
      workspace_id: input.workspaceId,
      limit: input.limit ?? 100,
    };
    if (input.afterSeq != null) params.after_seq = input.afterSeq;
    return this.request<SyncOutboxEntry[]>("GET", "/sync/outbox", undefined, params);
  }

  async ackSync(input: AckSyncInput): Promise<SyncCursor> {
    return this.request<SyncCursor>("POST", "/sync/ack", {
      node_id: input.nodeId,
      workspace_id: input.workspaceId,
      sequence_number: input.sequenceNumber,
    });
  }
}