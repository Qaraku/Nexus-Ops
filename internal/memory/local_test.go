package memory

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestLocalStore_SaveAndSearch(t *testing.T) {
	store := NewLocalStore(NewHashEmbedder(128))

	ctx := context.Background()
	rec := Record{
		ID:         "rec-1",
		Text:       "Task: Check disk space | Tool: shell | Result: 62% used",
		ExecutorID: "sre-disk",
		TaskID:     "check-disk",
		Tool:       "shell",
		CreatedAt:  time.Now(),
	}

	if err := store.Save(ctx, rec); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if store.Len() != 1 {
		t.Fatalf("Len() = %d, want 1", store.Len())
	}

	// Search with a similar query.
	results, err := store.Search(ctx, "check disk space usage", 5)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(results) == 0 {
		t.Fatal("expected at least 1 search result, got 0")
	}
	if results[0].ID != "rec-1" {
		t.Errorf("result ID = %q, want %q", results[0].ID, "rec-1")
	}
	if results[0].Score <= 0 {
		t.Errorf("result score should be > 0, got %f", results[0].Score)
	}
}

func TestLocalStore_SearchThreshold(t *testing.T) {
	store := NewLocalStore(NewHashEmbedder(128))
	ctx := context.Background()

	// Save a record about disk space.
	store.Save(ctx, Record{
		ID:   "rec-1",
		Text: "Task: Check disk space usage on production server",
	})

	// Search with a completely unrelated query — should get no results.
	results, err := store.Search(ctx, "quantum physics molecular biology", 5)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	// Results may or may not be empty depending on hash collisions;
	// any result should have very low score.
	for _, r := range results {
		if r.Score > 0.8 {
			t.Errorf("unrelated query should not have high-scoring results, got %f", r.Score)
		}
	}
}

func TestLocalStore_SearchLimit(t *testing.T) {
	store := NewLocalStore(NewHashEmbedder(128))
	ctx := context.Background()

	// Save 10 records about disk.
	for i := 0; i < 10; i++ {
		store.Save(ctx, Record{
			ID:   NewUUID(),
			Text: "Task: Check disk space usage and report capacity",
		})
	}

	// Search with limit of 3.
	results, err := store.Search(ctx, "check disk space", 3)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(results) > 3 {
		t.Errorf("expected at most 3 results, got %d", len(results))
	}
}

func TestLocalStore_SearchEmpty(t *testing.T) {
	store := NewLocalStore(NewHashEmbedder(128))
	ctx := context.Background()

	results, err := store.Search(ctx, "any query", 5)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(results) != 0 {
		t.Errorf("empty store should return 0 results, got %d", len(results))
	}
}

func TestLocalStore_SearchSortedByScore(t *testing.T) {
	store := NewLocalStore(NewHashEmbedder(256))
	ctx := context.Background()

	// Save records with varying similarity to "check disk".
	store.Save(ctx, Record{ID: "far", Text: "monitor network latency and bandwidth"})
	store.Save(ctx, Record{ID: "close", Text: "check disk space usage capacity"})
	store.Save(ctx, Record{ID: "mid", Text: "check cpu and disk system health"})

	results, err := store.Search(ctx, "check disk space", 10)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}

	// Results should be sorted by descending score.
	for i := 1; i < len(results); i++ {
		if results[i].Score > results[i-1].Score {
			t.Errorf("results not sorted: score[%d]=%f > score[%d]=%f",
				i, results[i].Score, i-1, results[i-1].Score)
		}
	}
}

func TestLocalStore_ConcurrentAccess(t *testing.T) {
	store := NewLocalStore(NewHashEmbedder(64))
	ctx := context.Background()

	var wg sync.WaitGroup
	// Concurrent writers.
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			store.Save(ctx, Record{
				ID:   NewUUID(),
				Text: "check disk space usage",
			})
		}()
	}
	// Concurrent readers.
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			store.Search(ctx, "disk space", 5)
		}()
	}
	wg.Wait()

	if store.Len() != 50 {
		t.Errorf("expected 50 records, got %d", store.Len())
	}
}

func TestLocalStore_Close(t *testing.T) {
	store := NewLocalStore(NewHashEmbedder(64))
	if err := store.Close(); err != nil {
		t.Errorf("Close() returned error: %v", err)
	}
}

func TestLocalStore_PreservesMetadata(t *testing.T) {
	store := NewLocalStore(NewHashEmbedder(128))
	ctx := context.Background()

	now := time.Now().Truncate(time.Second)
	store.Save(ctx, Record{
		ID:         "meta-1",
		Text:       "check disk space",
		WorkflowID: "wf-123",
		ExecutorID: "sre-disk",
		TaskID:     "check-disk",
		Tool:       "shell",
		CreatedAt:  now,
	})

	results, err := store.Search(ctx, "check disk space", 5)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(results) == 0 {
		t.Fatal("expected results")
	}

	r := results[0]
	if r.WorkflowID != "wf-123" {
		t.Errorf("WorkflowID = %q, want %q", r.WorkflowID, "wf-123")
	}
	if r.ExecutorID != "sre-disk" {
		t.Errorf("ExecutorID = %q, want %q", r.ExecutorID, "sre-disk")
	}
	if r.Tool != "shell" {
		t.Errorf("Tool = %q, want %q", r.Tool, "shell")
	}
	if !r.CreatedAt.Equal(now) {
		t.Errorf("CreatedAt = %v, want %v", r.CreatedAt, now)
	}
}
