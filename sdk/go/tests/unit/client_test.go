package continuum_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	continuum "github.com/bigwalkdoe/continuum/sdks/go"
)

const memoryJSON = `{
  "id": "m1",
  "workspace_id": "w1",
  "project_id": null,
  "memory_type": "note",
  "title": "hello",
  "content": "world",
  "lifecycle_status": "candidate",
  "verification_status": "unverified",
  "authority": "admin_api",
  "critical": false,
  "critical_review_at": null,
  "critical_expires_at": null,
  "created_at": "2027-01-01T00:00:00Z"
}`

func newClient(t *testing.T, handler http.HandlerFunc) (*continuum.Client, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := continuum.NewClient(server.URL, "test-token", continuum.WithHTTPClient(server.Client()))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return client, server
}

func decodeBody(t *testing.T, r *http.Request) map[string]any {
	t.Helper()
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	var body map[string]any
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Fatalf("decode body %q: %v", raw, err)
		}
	}
	return body
}

func TestNewClientRequiresBaseURLAndToken(t *testing.T) {
	if _, err := continuum.NewClient("", "token"); err == nil {
		t.Fatal("expected error for empty base URL")
	} else if _, ok := err.(*continuum.ConfigurationError); !ok {
		t.Fatalf("expected ConfigurationError, got %T", err)
	}
	if _, err := continuum.NewClient("http://example.test", ""); err == nil {
		t.Fatal("expected error for empty token")
	} else if _, ok := err.(*continuum.ConfigurationError); !ok {
		t.Fatalf("expected ConfigurationError, got %T", err)
	}
}

func TestCreateMemoryPostsBodyAndDecodesMemory(t *testing.T) {
	var gotPath, gotAuth string
	var gotBody map[string]any
	client, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotBody = decodeBody(t, r)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, memoryJSON)
	})

	memory, err := client.CreateMemory(context.Background(), continuum.CreateMemoryInput{
		WorkspaceID: "w1",
		MemoryType:  "note",
		Title:       "hello",
		Content:     "world",
	})
	if err != nil {
		t.Fatalf("CreateMemory: %v", err)
	}
	if memory.ID != "m1" || memory.LifecycleStatus != "candidate" {
		t.Fatalf("unexpected memory: %+v", memory)
	}
	if gotPath != "/memories" {
		t.Fatalf("path = %q, want /memories", gotPath)
	}
	if gotAuth != "Bearer test-token" {
		t.Fatalf("authorization = %q", gotAuth)
	}
	assertJSON(t, gotBody, map[string]any{
		"workspace_id": "w1",
		"memory_type":  "note",
		"title":        "hello",
		"content":      "world",
	})
}

func TestIngestIncludesSourceRef(t *testing.T) {
	var gotBody map[string]any
	client, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotBody = decodeBody(t, r)
		_, _ = io.WriteString(w, `{
			"memory": {"id":"m1","workspace_id":"w1","memory_type":"note","title":"t","content":"c","lifecycle_status":"candidate","verification_status":"unverified","authority":"ingest_api","critical":false,"created_at":"2027-01-01T00:00:00Z"},
			"idempotent": false,
			"source_event_id": "e1"
		}`)
	})

	sourceRef := "src-1"
	result, err := client.Ingest(context.Background(), continuum.IngestInput{
		CreateMemoryInput: continuum.CreateMemoryInput{
			WorkspaceID: "w1",
			MemoryType:  "note",
			Title:       "t",
			Content:     "c",
		},
		SourceRef: &sourceRef,
	})
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if result.Idempotent || result.SourceEventID == nil || *result.SourceEventID != "e1" {
		t.Fatalf("unexpected result: %+v", result)
	}
	assertJSON(t, gotBody, map[string]any{
		"workspace_id": "w1",
		"memory_type":  "note",
		"title":        "t",
		"content":      "c",
		"source_ref":   "src-1",
	})
}

func TestVerifyMemoryMapsAPIError(t *testing.T) {
	client, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/memories/m1/verify" {
			t.Errorf("path = %q", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `{"error":"insufficient capability: write required"}`)
	})

	_, err := client.VerifyMemory(context.Background(), continuum.VerifyMemoryInput{
		MemoryID: "m1",
		Verified: true,
		Force:    true,
	})
	var apiErr *continuum.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusForbidden {
		t.Fatalf("status = %d", apiErr.StatusCode)
	}
	if apiErr.Message != "insufficient capability: write required" {
		t.Fatalf("message = %q", apiErr.Message)
	}
	if !strings.Contains(apiErr.Body, "insufficient capability") {
		t.Fatalf("body = %q", apiErr.Body)
	}
}

func TestDeleteRelationSuccessAndNotFound(t *testing.T) {
	client, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			t.Errorf("method = %s", r.Method)
		}
		if r.URL.Path != "/relations/r1" {
			t.Errorf("path = %q", r.URL.Path)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	if err := client.DeleteRelation(context.Background(), "r1"); err != nil {
		t.Fatalf("DeleteRelation 204: %v", err)
	}

	client, _ = newClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"error":"relation not found"}`)
	})
	err := client.DeleteRelation(context.Background(), "missing")
	var apiErr *continuum.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 APIError, got %T: %v", err, err)
	}
}

func TestListMemoriesDoesNotFilter(t *testing.T) {
	var gotURL string
	client, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotURL = r.URL.RequestURI()
		_, _ = io.WriteString(w, "["+memoryJSON+"]")
	})
	memories, err := client.ListMemories(context.Background())
	if err != nil {
		t.Fatalf("ListMemories: %v", err)
	}
	if len(memories) != 1 || memories[0].ID != "m1" {
		t.Fatalf("unexpected memories: %+v", memories)
	}
	if gotURL != "/memories" {
		t.Fatalf("request URI = %q, want /memories", gotURL)
	}
}

func TestListSyncOutboxIncludesAfterSeqAndDefaultLimit(t *testing.T) {
	var gotURL string
	client, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotURL = r.URL.RequestURI()
		_, _ = io.WriteString(w, `[]`)
	})

	afterSeq := int64(7)
	if _, err := client.ListSyncOutbox(context.Background(), "w1", &afterSeq, 0); err != nil {
		t.Fatalf("ListSyncOutbox: %v", err)
	}
	if gotURL != "/sync/outbox?after_seq=7&limit=100&workspace_id=w1" {
		t.Fatalf("request URI = %q", gotURL)
	}

	gotURL = ""
	if _, err := client.ListSyncOutbox(context.Background(), "w1", nil, 50); err != nil {
		t.Fatalf("ListSyncOutbox: %v", err)
	}
	if gotURL != "/sync/outbox?limit=50&workspace_id=w1" {
		t.Fatalf("request URI = %q", gotURL)
	}
}

func TestTransportError(t *testing.T) {
	client, err := continuum.NewClient(
		"http://example.test",
		"token",
		continuum.WithHTTPClient(&http.Client{
			Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return nil, errors.New("socket closed")
			}),
		}),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	_, err = client.ListMemories(context.Background())
	var transportErr *continuum.TransportError
	if !errors.As(err, &transportErr) {
		t.Fatalf("expected *TransportError, got %T: %v", err, err)
	}
	if !strings.Contains(transportErr.Message, "transport failure") {
		t.Fatalf("message = %q", transportErr.Message)
	}
}

func TestInvalidJSONSuccessIsTransportError(t *testing.T) {
	client, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "not json")
	})
	_, err := client.ListMemories(context.Background())
	var transportErr *continuum.TransportError
	if !errors.As(err, &transportErr) {
		t.Fatalf("expected *TransportError, got %T: %v", err, err)
	}
}

func TestCompileContextDecodesPackageAndItems(t *testing.T) {
	var gotBody map[string]any
	client, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotBody = decodeBody(t, r)
		_, _ = io.WriteString(w, `{
			"package": {
				"id": "p1",
				"workspace_id": "w1",
				"task_description": "task",
				"policy_version": "v1",
				"model": "v1",
				"compiler_version": "simple-v1",
				"token_budget": 1000,
				"token_count": 10
			},
			"items": [
				{"memory_id":"m1","rank":1,"inclusion_reason":"score","critical":false}
			],
			"budget_exceeded": false
		}`)
	})

	result, err := client.CompileContext(context.Background(), continuum.CompileContextInput{
		WorkspaceID:     "w1",
		TaskDescription: "task",
		TokenBudget:     1000,
	})
	if err != nil {
		t.Fatalf("CompileContext: %v", err)
	}
	if result.Package.ID != "p1" || len(result.Items) != 1 || result.Items[0].MemoryID != "m1" {
		t.Fatalf("unexpected result: %+v", result)
	}
	assertJSON(t, gotBody, map[string]any{
		"workspace_id":     "w1",
		"task_description": "task",
		"token_budget":     float64(1000),
	})
}

func TestAckSyncPostsBodyAndDecodesCursor(t *testing.T) {
	var gotBody map[string]any
	client, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotBody = decodeBody(t, r)
		_, _ = io.WriteString(w, `{"node_id":"n1","workspace_id":"w1","last_acknowledged_sequence":99}`)
	})
	cursor, err := client.AckSync(context.Background(), continuum.AckSyncInput{
		NodeID:         "n1",
		WorkspaceID:    "w1",
		SequenceNumber: 99,
	})
	if err != nil {
		t.Fatalf("AckSync: %v", err)
	}
	if cursor.LastAcknowledgedSequence != 99 {
		t.Fatalf("cursor = %+v", cursor)
	}
	assertJSON(t, gotBody, map[string]any{
		"node_id":         "n1",
		"workspace_id":    "w1",
		"sequence_number": float64(99),
	})
}

func assertJSON(t *testing.T, got, want map[string]any) {
	t.Helper()
	for key, wantValue := range want {
		gotValue, ok := got[key]
		if !ok {
			t.Errorf("missing key %q in %v", key, got)
			continue
		}
		if !jsonEqual(gotValue, wantValue) {
			t.Errorf("%q = %v, want %v", key, gotValue, wantValue)
		}
	}
}

func jsonEqual(got, want any) bool {
	gotJSON, err1 := json.Marshal(got)
	wantJSON, err2 := json.Marshal(want)
	if err1 != nil || err2 != nil {
		return false
	}
	return string(gotJSON) == string(wantJSON)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}
