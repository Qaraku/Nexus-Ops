package memory

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// mockQdrant creates an httptest server that simulates Qdrant REST API
// endpoints. It records requests for verification and serves canned responses.
func mockQdrant(t *testing.T, handler http.HandlerFunc) (*httptest.Server, *QdrantClient) {
	t.Helper()
	srv := httptest.NewServer(handler)
	client := NewQdrantClient("ignored", "test_collection")
	client.SetBaseURL(srv.URL)
	client.SetHTTPClient(srv.Client())
	return srv, client
}

func TestQdrantClient_EnsureCollection_Exists(t *testing.T) {
	srv, client := mockQdrant(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`{"result": {"status": "green"}}`))
			return
		}
		t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
	})
	defer srv.Close()

	err := client.EnsureCollection(context.Background(), 128)
	if err != nil {
		t.Fatalf("EnsureCollection: %v", err)
	}
}

func TestQdrantClient_EnsureCollection_Created(t *testing.T) {
	var putCalled bool
	srv, client := mockQdrant(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			// Collection doesn't exist.
			w.WriteHeader(http.StatusNotFound)
			w.Write([]byte(`{"status": {"error": "not found"}}`))
		case http.MethodPut:
			putCalled = true
			// Verify request body contains correct vector config.
			var body map[string]interface{}
			json.NewDecoder(r.Body).Decode(&body)
			vectors, ok := body["vectors"].(map[string]interface{})
			if !ok {
				t.Error("missing vectors in create request")
			}
			if size, ok := vectors["size"].(float64); !ok || int(size) != 128 {
				t.Errorf("size = %v, want 128", vectors["size"])
			}
			if dist, ok := vectors["distance"].(string); !ok || dist != "Cosine" {
				t.Errorf("distance = %v, want Cosine", vectors["distance"])
			}
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`{"result": true}`))
		default:
			t.Errorf("unexpected method: %s", r.Method)
		}
	})
	defer srv.Close()

	err := client.EnsureCollection(context.Background(), 128)
	if err != nil {
		t.Fatalf("EnsureCollection: %v", err)
	}
	if !putCalled {
		t.Error("expected PUT to create collection")
	}
}

func TestQdrantClient_EnsureCollection_CreateError(t *testing.T) {
	srv, client := mockQdrant(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte(`{"status":{"error":"disk full"}}`))
	})
	defer srv.Close()

	err := client.EnsureCollection(context.Background(), 128)
	if err == nil {
		t.Fatal("expected error for failed collection creation")
	}
}

func TestQdrantClient_Upsert(t *testing.T) {
	var received map[string]interface{}
	srv, client := mockQdrant(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			t.Errorf("expected PUT, got %s", r.Method)
		}
		json.NewDecoder(r.Body).Decode(&received)
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"result":{"status":"completed"}}`))
	})
	defer srv.Close()

	vec := []float32{0.1, 0.2, 0.3}
	payload := map[string]interface{}{"text": "hello", "tool": "shell"}

	err := client.Upsert(context.Background(), "test-uuid-1234", vec, payload)
	if err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	// Verify the request body structure.
	points, ok := received["points"].([]interface{})
	if !ok || len(points) != 1 {
		t.Fatalf("expected 1 point, got %v", received["points"])
	}
	point := points[0].(map[string]interface{})
	if point["id"] != "test-uuid-1234" {
		t.Errorf("point id = %v, want %q", point["id"], "test-uuid-1234")
	}
}

func TestQdrantClient_Upsert_Error(t *testing.T) {
	srv, client := mockQdrant(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte(`{"status":{"error":"invalid vector"}}`))
	})
	defer srv.Close()

	err := client.Upsert(context.Background(), "id", []float32{1}, nil)
	if err == nil {
		t.Fatal("expected error for failed upsert")
	}
}

func TestQdrantClient_Search(t *testing.T) {
	srv, client := mockQdrant(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("expected POST, got %s", r.Method)
		}
		resp := `{
			"result": [
				{
					"id": "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
					"score": 0.95,
					"payload": {
						"text": "check disk space",
						"tool": "shell",
						"executor_id": "sre-disk"
					}
				},
				{
					"id": "11111111-2222-4333-8444-555555555555",
					"score": 0.72,
					"payload": {
						"text": "monitor disk usage",
						"tool": "metrics"
					}
				}
			]
		}`
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(resp))
	})
	defer srv.Close()

	results, err := client.Search(context.Background(), []float32{0.1, 0.2}, 5, 0.5)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(results))
	}

	if results[0].ID != "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee" {
		t.Errorf("result[0].ID = %q", results[0].ID)
	}
	if results[0].Score != 0.95 {
		t.Errorf("result[0].Score = %f, want 0.95", results[0].Score)
	}
	if results[0].Payload["tool"] != "shell" {
		t.Errorf("result[0].Payload[tool] = %v, want shell", results[0].Payload["tool"])
	}
	if results[1].Score != 0.72 {
		t.Errorf("result[1].Score = %f, want 0.72", results[1].Score)
	}
}

func TestQdrantClient_Search_Error(t *testing.T) {
	srv, client := mockQdrant(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte(`service unavailable`))
	})
	defer srv.Close()

	_, err := client.Search(context.Background(), []float32{0.1}, 5, 0.3)
	if err == nil {
		t.Fatal("expected error for failed search")
	}
}

func TestQdrantClient_Search_EmptyResult(t *testing.T) {
	srv, client := mockQdrant(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"result": []}`))
	})
	defer srv.Close()

	results, err := client.Search(context.Background(), []float32{0.1}, 5, 0.3)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(results) != 0 {
		t.Errorf("expected 0 results, got %d", len(results))
	}
}

// TestVectorStore_Integration tests the VectorStore with a mock Qdrant backend.
func TestVectorStore_Integration(t *testing.T) {
	var upsertCalled, searchCalled bool

	mux := http.NewServeMux()
	mux.HandleFunc("/collections/test_collection", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"result": {"status": "green"}}`))
	})
	mux.HandleFunc("/collections/test_collection/points", func(w http.ResponseWriter, r *http.Request) {
		upsertCalled = true
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"result":{"status":"completed"}}`))
	})
	mux.HandleFunc("/collections/test_collection/points/search", func(w http.ResponseWriter, r *http.Request) {
		searchCalled = true
		resp := `{"result":[{"id":"abc-123","score":0.88,"payload":{"text":"disk check","executor_id":"sre","tool":"shell","created_at":"2026-01-01T00:00:00Z"}}]}`
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(resp))
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	embedder := NewHashEmbedder(64)
	client := NewQdrantClient("ignored", "test_collection")
	client.SetBaseURL(srv.URL)
	client.SetHTTPClient(srv.Client())

	store, err := NewVectorStore(embedder, client, testLogger())
	if err != nil {
		t.Fatalf("NewVectorStore: %v", err)
	}

	ctx := context.Background()

	// Save a record.
	err = store.Save(ctx, Record{
		ID:         NewUUID(),
		Text:       "check disk space",
		ExecutorID: "sre-disk",
		Tool:       "shell",
	})
	if err != nil {
		t.Fatalf("Save: %v", err)
	}
	if !upsertCalled {
		t.Error("expected Upsert to be called")
	}

	// Search.
	results, err := store.Search(ctx, "disk check", 5)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if !searchCalled {
		t.Error("expected Search to be called")
	}
	if len(results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(results))
	}
	if results[0].ExecutorID != "sre" {
		t.Errorf("ExecutorID = %q, want %q", results[0].ExecutorID, "sre")
	}
	if results[0].Tool != "shell" {
		t.Errorf("Tool = %q, want %q", results[0].Tool, "shell")
	}
	if results[0].CreatedAt.Year() != 2026 {
		t.Errorf("CreatedAt year = %d, want 2026", results[0].CreatedAt.Year())
	}
}

func TestVectorStore_Close(t *testing.T) {
	srv, client := mockQdrant(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"result":{}}`))
	})
	defer srv.Close()

	store, err := NewVectorStore(NewHashEmbedder(32), client, testLogger())
	if err != nil {
		t.Fatalf("NewVectorStore: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

func TestPayloadString(t *testing.T) {
	m := map[string]interface{}{
		"text": "hello",
		"num":  42,
	}
	if got := payloadString(m, "text"); got != "hello" {
		t.Errorf("payloadString(text) = %q, want %q", got, "hello")
	}
	if got := payloadString(m, "num"); got != "" {
		t.Errorf("payloadString(num) = %q, want empty (not a string)", got)
	}
	if got := payloadString(m, "missing"); got != "" {
		t.Errorf("payloadString(missing) = %q, want empty", got)
	}
}
