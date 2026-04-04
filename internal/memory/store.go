package memory

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// VectorStore implements Store backed by a Qdrant vector database.
// It combines an Embedder (text → vector) with a QdrantClient
// (vector → storage/search) to provide semantic search over stored records.
type VectorStore struct {
	embedder Embedder
	client   *QdrantClient
	logger   *slog.Logger
}

// NewVectorStore creates a VectorStore and ensures the Qdrant collection
// exists. Returns an error if the Qdrant instance is unreachable.
func NewVectorStore(embedder Embedder, client *QdrantClient, logger *slog.Logger) (*VectorStore, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := client.EnsureCollection(ctx, embedder.Dim()); err != nil {
		return nil, fmt.Errorf("memory: ensure collection: %w", err)
	}

	logger.Info("vector store initialized",
		"dim", embedder.Dim(),
		"collection", client.collection,
	)

	return &VectorStore{
		embedder: embedder,
		client:   client,
		logger:   logger,
	}, nil
}

// Save embeds the record's text and persists it to Qdrant with metadata.
func (s *VectorStore) Save(ctx context.Context, rec Record) error {
	vec := s.embedder.Embed(rec.Text)

	payload := map[string]interface{}{
		"text":        rec.Text,
		"workflow_id": rec.WorkflowID,
		"executor_id": rec.ExecutorID,
		"task_id":     rec.TaskID,
		"tool":        rec.Tool,
		"created_at":  rec.CreatedAt.Format(time.RFC3339),
	}

	if err := s.client.Upsert(ctx, rec.ID, vec, payload); err != nil {
		return fmt.Errorf("memory: save: %w", err)
	}

	s.logger.Debug("memory record saved", "id", rec.ID, "executor_id", rec.ExecutorID)
	return nil
}

// Search embeds the query text and finds similar records in Qdrant.
// Returns up to limit results with similarity score ≥ 0.3.
func (s *VectorStore) Search(ctx context.Context, text string, limit int) ([]Record, error) {
	vec := s.embedder.Embed(text)

	results, err := s.client.Search(ctx, vec, limit, 0.3)
	if err != nil {
		return nil, fmt.Errorf("memory: search: %w", err)
	}

	records := make([]Record, len(results))
	for i, r := range results {
		records[i] = Record{
			ID:         r.ID,
			Text:       payloadString(r.Payload, "text"),
			WorkflowID: payloadString(r.Payload, "workflow_id"),
			ExecutorID: payloadString(r.Payload, "executor_id"),
			TaskID:     payloadString(r.Payload, "task_id"),
			Tool:       payloadString(r.Payload, "tool"),
			Score:      r.Score,
		}
		if ts := payloadString(r.Payload, "created_at"); ts != "" {
			if t, err := time.Parse(time.RFC3339, ts); err == nil {
				records[i].CreatedAt = t
			}
		}
	}

	s.logger.Debug("memory search completed", "query_len", len(text), "results", len(records))
	return records, nil
}

// Close is a no-op for VectorStore (HTTP client has no persistent connection).
func (s *VectorStore) Close() error { return nil }

// payloadString safely extracts a string value from a Qdrant payload map.
func payloadString(m map[string]interface{}, key string) string {
	if v, ok := m[key]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}
