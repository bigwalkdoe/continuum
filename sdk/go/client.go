// Package continuum provides a sync-only Go client for the Continuum memory
// plane. It is a thin client for the existing admin API: lifecycle, policy, and
// sync enforcement remain in Continuum and the database/RLS layers.
package continuum

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const defaultTimeout = 10 * time.Second

// Client is a sync-only Continuum API client. Create one with NewClient and
// pass it a context on every call.
type Client struct {
	baseURL    string
	token      string
	httpClient *http.Client
}

// Option customizes a Client.
type Option func(*Client)

// WithHTTPClient replaces the underlying HTTP client.
func WithHTTPClient(httpClient *http.Client) Option {
	return func(c *Client) {
		if httpClient != nil {
			c.httpClient = httpClient
		}
	}
}

// WithTimeout sets the request timeout, preserving any custom transport.
func WithTimeout(timeout time.Duration) Option {
	return func(c *Client) {
		if c.httpClient == nil {
			c.httpClient = &http.Client{Timeout: timeout}
			return
		}
		cloned := *c.httpClient
		cloned.Timeout = timeout
		c.httpClient = &cloned
	}
}

// NewClient returns a client for baseURL (the admin API root) using token.
// Both are required; the SDK never creates or rotates credentials.
func NewClient(baseURL, token string, opts ...Option) (*Client, error) {
	baseURL = strings.TrimRight(baseURL, "/")
	if baseURL == "" {
		return nil, &ConfigurationError{Message: "baseURL is required"}
	}
	if token == "" {
		return nil, &ConfigurationError{Message: "token is required"}
	}
	c := &Client{
		baseURL:    baseURL,
		token:      token,
		httpClient: &http.Client{Timeout: defaultTimeout},
	}
	for _, opt := range opts {
		opt(c)
	}
	return c, nil
}

// do sends a request and decodes the response into out. A 204/205 or empty 2xx
// body is successful and leaves out untouched. Non-2xx responses return an
// *APIError; transport and decoding failures return *TransportError.
func (c *Client) do(
	ctx context.Context,
	method, path string,
	body, out any,
) error {
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return &TransportError{
				Message: fmt.Sprintf("encode request body for %s %s: %v", method, path, err),
				Cause:   err,
			}
		}
		reader = bytes.NewReader(payload)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return &TransportError{
			Message: fmt.Sprintf("build request %s %s: %v", method, path, err),
			Cause:   err,
		}
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return &TransportError{
			Message: fmt.Sprintf("transport failure: %s %s: %v", method, path, err),
			Cause:   err,
		}
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return &TransportError{
			Message: fmt.Sprintf("read response for %s %s: %v", method, path, err),
			Cause:   err,
		}
	}

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		message := strings.TrimSpace(string(data))
		if len(message) > 500 {
			message = message[:500]
		}
		var apiErr struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(data, &apiErr) == nil && apiErr.Error != "" {
			message = apiErr.Error
		}
		return &APIError{
			StatusCode: resp.StatusCode,
			Message:    message,
			Body:       string(data),
		}
	}

	if out == nil {
		return nil
	}
	if resp.StatusCode == http.StatusNoContent || len(data) == 0 {
		return nil
	}
	if err := json.Unmarshal(data, out); err != nil {
		return &TransportError{
			Message: fmt.Sprintf("invalid JSON response from %s %s: %v", method, path, err),
			Cause:   err,
		}
	}
	return nil
}

func queryString(values url.Values) string {
	if len(values) == 0 {
		return ""
	}
	return "?" + values.Encode()
}

// CreateWorkspace creates a personal or organization-scoped workspace.
func (c *Client) CreateWorkspace(
	ctx context.Context,
	input CreateWorkspaceInput,
) (Workspace, error) {
	var workspace Workspace
	err := c.do(ctx, http.MethodPost, "/workspaces", input, &workspace)
	return workspace, err
}

// ListWorkspaces lists every workspace the token can access.
func (c *Client) ListWorkspaces(ctx context.Context) ([]Workspace, error) {
	var workspaces []Workspace
	err := c.do(ctx, http.MethodGet, "/workspaces", nil, &workspaces)
	return workspaces, err
}

// CreateMemory creates a candidate memory.
func (c *Client) CreateMemory(
	ctx context.Context,
	input CreateMemoryInput,
) (Memory, error) {
	var memory Memory
	err := c.do(ctx, http.MethodPost, "/memories", input, &memory)
	return memory, err
}

// Ingest creates or returns the memory for a natural key. The API is
// idempotent: repeating the same input returns the existing memory with
// Idempotent=true.
func (c *Client) Ingest(
	ctx context.Context,
	input IngestInput,
) (IngestResult, error) {
	var result IngestResult
	err := c.do(ctx, http.MethodPost, "/ingest", input, &result)
	return result, err
}

// GetMemory returns a memory by ID.
func (c *Client) GetMemory(
	ctx context.Context,
	memoryID string,
) (Memory, error) {
	var memory Memory
	err := c.do(ctx, http.MethodGet, "/memories/"+memoryID, nil, &memory)
	return memory, err
}

// ListMemories lists every memory the token can access. The v0.1 API has no
// workspace filter or pagination; filter client-side when needed.
func (c *Client) ListMemories(ctx context.Context) ([]Memory, error) {
	var memories []Memory
	err := c.do(ctx, http.MethodGet, "/memories", nil, &memories)
	return memories, err
}

// AcceptMemory moves a memory from candidate to accepted.
func (c *Client) AcceptMemory(
	ctx context.Context,
	memoryID string,
) (Memory, error) {
	var memory Memory
	err := c.do(ctx, http.MethodPost, "/memories/"+memoryID+"/accept", nil, &memory)
	return memory, err
}

// VerifyMemory verifies (or, with Verified=false, unverifies) a memory. Force
// bypasses evidence checks for the contract/development paths.
func (c *Client) VerifyMemory(
	ctx context.Context,
	input VerifyMemoryInput,
) (Memory, error) {
	var memory Memory
	err := c.do(ctx, http.MethodPost, "/memories/"+input.MemoryID+"/verify", input, &memory)
	return memory, err
}

// ActivateMemory moves a verified memory to active.
func (c *Client) ActivateMemory(
	ctx context.Context,
	memoryID string,
) (Memory, error) {
	var memory Memory
	err := c.do(ctx, http.MethodPost, "/memories/"+memoryID+"/activate", nil, &memory)
	return memory, err
}

// SupersedeMemory marks the target memory as superseded by the replacement.
func (c *Client) SupersedeMemory(
	ctx context.Context,
	input SupersedeMemoryInput,
) (Memory, error) {
	var memory Memory
	err := c.do(ctx, http.MethodPost, "/memories/"+input.MemoryID+"/supersede", input, &memory)
	return memory, err
}

// ContestMemory toggles a memory's contested status.
func (c *Client) ContestMemory(
	ctx context.Context,
	input ContestMemoryInput,
) (Memory, error) {
	var memory Memory
	err := c.do(ctx, http.MethodPost, "/memories/"+input.MemoryID+"/contest", input, &memory)
	return memory, err
}

// ArchiveMemory archives a memory.
func (c *Client) ArchiveMemory(
	ctx context.Context,
	memoryID string,
) (Memory, error) {
	var memory Memory
	err := c.do(ctx, http.MethodPost, "/memories/"+memoryID+"/archive", nil, &memory)
	return memory, err
}

// MergeMemory merges source into target (admin-only; requires manage_orgs).
func (c *Client) MergeMemory(
	ctx context.Context,
	input MergeMemoryInput,
) (Memory, error) {
	var memory Memory
	err := c.do(ctx, http.MethodPost, "/memories/"+input.MemoryID+"/merge", input, &memory)
	return memory, err
}

// CreateRelation creates an idempotent directed relation between two memories.
func (c *Client) CreateRelation(
	ctx context.Context,
	input CreateRelationInput,
) (Relation, error) {
	var relation Relation
	err := c.do(ctx, http.MethodPost, "/relations", input, &relation)
	return relation, err
}

// ListRelations lists relations for a workspace, or all accessible relations
// when workspaceID is empty.
func (c *Client) ListRelations(
	ctx context.Context,
	workspaceID string,
) ([]Relation, error) {
	path := "/relations"
	if workspaceID != "" {
		values := url.Values{}
		values.Set("workspace_id", workspaceID)
		path += queryString(values)
	}
	var relations []Relation
	err := c.do(ctx, http.MethodGet, path, nil, &relations)
	return relations, err
}

// DeleteRelation removes a relation. A 204 is success.
func (c *Client) DeleteRelation(
	ctx context.Context,
	relationID string,
) error {
	return c.do(ctx, http.MethodDelete, "/relations/"+relationID, nil, nil)
}

// StartSession starts an agent execution session.
func (c *Client) StartSession(
	ctx context.Context,
	input StartSessionInput,
) (Session, error) {
	var session Session
	err := c.do(ctx, http.MethodPost, "/sessions", input, &session)
	return session, err
}

// GetSession returns a session.
func (c *Client) GetSession(
	ctx context.Context,
	sessionID string,
) (Session, error) {
	var session Session
	err := c.do(ctx, http.MethodGet, "/sessions/"+sessionID, nil, &session)
	return session, err
}

// EndSession ends a session.
func (c *Client) EndSession(
	ctx context.Context,
	sessionID string,
) (Session, error) {
	var session Session
	err := c.do(ctx, http.MethodPost, "/sessions/"+sessionID+"/end", nil, &session)
	return session, err
}

// CreateCheckpoint appends a checkpoint to a session. The API assigns the
// sequence number (first checkpoint is 1); callers should not set it.
func (c *Client) CreateCheckpoint(
	ctx context.Context,
	input CreateCheckpointInput,
) (Checkpoint, error) {
	var checkpoint Checkpoint
	err := c.do(ctx, http.MethodPost, "/sessions/"+input.SessionID+"/checkpoints", input, &checkpoint)
	return checkpoint, err
}

// LatestCheckpoint returns the most recent checkpoint for a session.
func (c *Client) LatestCheckpoint(
	ctx context.Context,
	sessionID string,
) (Checkpoint, error) {
	var checkpoint Checkpoint
	err := c.do(ctx, http.MethodGet, "/sessions/"+sessionID+"/checkpoints/latest", nil, &checkpoint)
	return checkpoint, err
}

// CompileContext compiles a context package for a task.
func (c *Client) CompileContext(
	ctx context.Context,
	input CompileContextInput,
) (CompileContextResult, error) {
	var result CompileContextResult
	err := c.do(ctx, http.MethodPost, "/context", input, &result)
	return result, err
}

// ListContextPackages lists compiled context packages for a workspace, newest
// first. A non-positive limit defaults to 50.
func (c *Client) ListContextPackages(
	ctx context.Context,
	workspaceID string,
	limit int,
) ([]ContextPackage, error) {
	if limit <= 0 {
		limit = 50
	}
	values := url.Values{}
	values.Set("workspace_id", workspaceID)
	values.Set("limit", fmt.Sprintf("%d", limit))
	var packages []ContextPackage
	err := c.do(ctx, http.MethodGet, "/context"+queryString(values), nil, &packages)
	return packages, err
}

// GetContext returns a compiled package with its items.
func (c *Client) GetContext(
	ctx context.Context,
	packageID string,
) (CompileContextResult, error) {
	var result CompileContextResult
	err := c.do(ctx, http.MethodGet, "/context/"+packageID, nil, &result)
	return result, err
}

// ListSyncOutbox lists pending/outbox entries for a workspace. A non-positive
// limit defaults to 100; afterSeq is optional.
func (c *Client) ListSyncOutbox(
	ctx context.Context,
	workspaceID string,
	afterSeq *int64,
	limit int,
) ([]SyncOutboxEntry, error) {
	if limit <= 0 {
		limit = 100
	}
	values := url.Values{}
	values.Set("workspace_id", workspaceID)
	values.Set("limit", fmt.Sprintf("%d", limit))
	if afterSeq != nil {
		values.Set("after_seq", fmt.Sprintf("%d", *afterSeq))
	}
	var entries []SyncOutboxEntry
	err := c.do(ctx, http.MethodGet, "/sync/outbox"+queryString(values), nil, &entries)
	return entries, err
}

// AckSync advances the node/workspace cursor to the given sequence. The API
// uses a monotonic maximum, so acking an older sequence is a no-op.
func (c *Client) AckSync(
	ctx context.Context,
	input AckSyncInput,
) (SyncCursor, error) {
	var cursor SyncCursor
	err := c.do(ctx, http.MethodPost, "/sync/ack", input, &cursor)
	return cursor, err
}
