package memory

import (
	"context"
	"sort"
	"sync"
)

// LocalStore implements Store using an in-memory slice with brute-force
// cosine similarity search. It serves two purposes:
//   - Testing: deterministic behavior without a running Qdrant instance.
//   - Fallback: graceful degradation when Qdrant is unavailable.
//
// All methods are safe for concurrent use.
type LocalStore struct {
	embedder  Embedder
	threshold float32

	mu      sync.RWMutex
	records []storedRecord
}

// storedRecord pairs a Record with its pre-computed embedding vector.
type storedRecord struct {
	Record
	vector []float32
}

// NewLocalStore creates an in-memory store with the given embedder.
// The similarity threshold defaults to 0.3 (matching VectorStore behavior).
func NewLocalStore(embedder Embedder) *LocalStore {
	return &LocalStore{
		embedder:  embedder,
		threshold: 0.3,
	}
}

// Save embeds the record's text and appends it to the in-memory slice.
func (s *LocalStore) Save(_ context.Context, rec Record) error {
	vec := s.embedder.Embed(rec.Text)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, storedRecord{Record: rec, vector: vec})
	return nil
}

// Search computes cosine similarity between the query and all stored
// records, returning up to limit results above the similarity threshold
// sorted by descending score.
func (s *LocalStore) Search(_ context.Context, text string, limit int) ([]Record, error) {
	queryVec := s.embedder.Embed(text)

	s.mu.RLock()
	defer s.mu.RUnlock()

	type scored struct {
		Record
		score float32
	}

	var hits []scored
	for _, sr := range s.records {
		sim := CosineSimilarity(queryVec, sr.vector)
		if sim >= s.threshold {
			r := sr.Record
			r.Score = sim
			hits = append(hits, scored{Record: r, score: sim})
		}
	}

	// Sort by descending similarity score.
	sort.Slice(hits, func(i, j int) bool {
		return hits[i].score > hits[j].score
	})

	if len(hits) > limit {
		hits = hits[:limit]
	}

	results := make([]Record, len(hits))
	for i, h := range hits {
		results[i] = h.Record
	}
	return results, nil
}

// Close is a no-op for LocalStore.
func (s *LocalStore) Close() error { return nil }

// Len returns the number of records in the store. Useful for testing.
func (s *LocalStore) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.records)
}
