// Command agent is a minimal agent loop against a local Continuum stack.
//
// It creates a personal workspace, ingests and promotes a memory, links it to a
// second memory with a relation, records a session checkpoint, compiles a
// context package, and acknowledges the sync outbox. Exits 0 on success.
//
// Configuration: CONTINUUM_API_URL / CONTINUUM_API_TOKEN (or the SDK_API_*
// variables used by the contract harness). No automatic retries are performed.
//
// Run from the SDK root with a local stack:
//
//	go run ./examples/agent
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	continuum "github.com/bigwalkdoe/continuum/sdks/go"
)

func main() {
	baseURL := os.Getenv("CONTINUUM_API_URL")
	if baseURL == "" {
		baseURL = os.Getenv("SDK_API_BASE")
	}
	token := os.Getenv("CONTINUUM_API_TOKEN")
	if token == "" {
		token = os.Getenv("SDK_API_TOKEN")
	}
	if baseURL == "" || token == "" {
		fmt.Fprintln(os.Stderr, "Set CONTINUUM_API_URL and CONTINUUM_API_TOKEN (or SDK_API_BASE / SDK_API_TOKEN) first.")
		os.Exit(2)
	}

	ctx := context.Background()
	client, err := continuum.NewClient(strings.TrimRight(baseURL, "/"), token)
	if err != nil {
		fail(err)
	}

	workspace, err := client.CreateWorkspace(ctx, continuum.CreateWorkspaceInput{
		Name: fmt.Sprintf("agent-demo-%d", time.Now().UnixNano()),
	})
	if err != nil {
		fail(err)
	}
	fmt.Printf("workspace: %s\n", workspace.ID)

	first, err := client.Ingest(ctx, continuum.IngestInput{
		CreateMemoryInput: continuum.CreateMemoryInput{
			WorkspaceID: workspace.ID,
			MemoryType:  "note",
			Title:       "task output",
			Content:     "the agent produced this result",
		},
	})
	if err != nil {
		fail(err)
	}
	fmt.Printf("ingested: %s (idempotent=%t)\n", first.Memory.ID, first.Idempotent)

	accepted, err := client.AcceptMemory(ctx, first.Memory.ID)
	if err != nil {
		fail(err)
	}
	verified, err := client.VerifyMemory(ctx, continuum.VerifyMemoryInput{
		MemoryID: accepted.ID,
		Verified: true,
		Force:    true, // no evidence required for the contract stack
	})
	if err != nil {
		fail(err)
	}
	active, err := client.ActivateMemory(ctx, verified.ID)
	if err != nil {
		fail(err)
	}
	fmt.Printf("lifecycle: %s\n", active.LifecycleStatus)

	second, err := client.CreateMemory(ctx, continuum.CreateMemoryInput{
		WorkspaceID: workspace.ID,
		MemoryType:  "note",
		Title:       "supporting context",
		Content:     "supporting evidence for the result",
	})
	if err != nil {
		fail(err)
	}
	relation, err := client.CreateRelation(ctx, continuum.CreateRelationInput{
		WorkspaceID:    workspace.ID,
		SourceMemoryID: second.ID,
		TargetMemoryID: first.Memory.ID,
		RelationType:   "SUPPORTS",
		Confidence:     float64Pointer(0.8),
	})
	if err != nil {
		fail(err)
	}
	fmt.Printf("relation: %s (%s)\n", relation.ID, relation.RelationType)

	session, err := client.StartSession(ctx, continuum.StartSessionInput{
		WorkspaceID: workspace.ID,
		Objective:   strPointer("complete the task"),
	})
	if err != nil {
		fail(err)
	}
	cursor := int64(1)
	checkpoint, err := client.CreateCheckpoint(ctx, continuum.CreateCheckpointInput{
		SessionID:         session.ID,
		Summary:           strPointer("task complete"),
		ProjectState:      map[string]any{"step": "final"},
		TaskState:         map[string]any{"phase": "done"},
		SourceEventCursor: &cursor,
	})
	if err != nil {
		fail(err)
	}
	latest, err := client.LatestCheckpoint(ctx, session.ID)
	if err != nil {
		fail(err)
	}
	fmt.Printf("checkpoint: %s (sequence=%d, cursor=%d)\n", checkpoint.ID, checkpoint.SequenceNumber, derefInt64(checkpoint.SourceEventCursor))
	if latest.ID != checkpoint.ID {
		fail(fmt.Errorf("latest checkpoint mismatch: got %s, want %s", latest.ID, checkpoint.ID))
	}
	if _, err := client.EndSession(ctx, session.ID); err != nil {
		fail(err)
	}

	compiled, err := client.CompileContext(ctx, continuum.CompileContextInput{
		WorkspaceID:     workspace.ID,
		TaskDescription: "complete the task",
		TokenBudget:     2000,
	})
	if err != nil {
		fail(err)
	}
	fmt.Printf("context: %s with %d items (budget_exceeded=%t)\n", compiled.Package.ID, len(compiled.Items), compiled.BudgetExceeded)

	entries, err := client.ListSyncOutbox(ctx, workspace.ID, nil, 100)
	if err != nil {
		fail(err)
	}
	if len(entries) > 0 {
		sequence := entries[0].SequenceNumber
		for _, entry := range entries[1:] {
			if entry.SequenceNumber > sequence {
				sequence = entry.SequenceNumber
			}
		}
		cursor, err := client.AckSync(ctx, continuum.AckSyncInput{
			NodeID:         "00000000-0000-4000-8000-0000000000aa",
			WorkspaceID:    workspace.ID,
			SequenceNumber: sequence,
		})
		if err != nil {
			fail(err)
		}
		fmt.Printf("sync: acked through %d (%d outbox entries)\n", cursor.LastAcknowledgedSequence, len(entries))
	} else {
		fmt.Println("sync: no outbox entries")
	}

	packages, err := client.ListContextPackages(ctx, workspace.ID, 20)
	if err != nil {
		fail(err)
	}
	memories, err := client.ListMemories(ctx)
	if err != nil {
		fail(err)
	}
	fmt.Printf("packages: %d; memories: %d\n", len(packages), len(memories))
}

func float64Pointer(value float64) *float64 { return &value }

func strPointer(value string) *string { return &value }

func derefInt64(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func fail(err error) {
	var apiErr *continuum.APIError
	if errors.As(err, &apiErr) {
		fmt.Fprintf(os.Stderr, "API error %d: %s\n", apiErr.StatusCode, apiErr.Message)
		if apiErr.Body != "" {
			fmt.Fprintln(os.Stderr, apiErr.Body)
		}
		os.Exit(1)
	}
	var transportErr *continuum.TransportError
	if errors.As(err, &transportErr) {
		fmt.Fprintf(os.Stderr, "transport error: %v\n", err)
		os.Exit(1)
	}
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
