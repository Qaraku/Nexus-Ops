package memory

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// VectorStore 是基于 Qdrant 的 Store 实现。
// 它将 Embedder（文本 -> 向量）与 QdrantClient（向量 -> 存储/检索）组合起来，
// 提供对历史记录的语义检索能力。
type VectorStore struct {
	embedder Embedder
	client   *QdrantClient
	logger   *slog.Logger
}

// NewVectorStore 创建 VectorStore，并确保目标 Qdrant 集合已就绪。
// 若 Qdrant 不可达或集合初始化失败，会直接返回错误。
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

// Save 对记录文本做向量化，并连同元数据一起写入 Qdrant。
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

// Search 对查询文本做向量化，并在 Qdrant 中检索相似记录。
// 返回最多 limit 条结果，默认阈值为相似度 >= 0.3。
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
		// created_at 解析失败时保持零值，不影响主检索流程。
		if ts := payloadString(r.Payload, "created_at"); ts != "" {
			if t, err := time.Parse(time.RFC3339, ts); err == nil {
				records[i].CreatedAt = t
			}
		}
	}

	s.logger.Debug("memory search completed", "query_len", len(text), "results", len(records))
	return records, nil
}

// Close 对 VectorStore 无实际操作（HTTP 客户端无显式持久连接需要关闭）。
func (s *VectorStore) Close() error { return nil }

// payloadString 从 Qdrant payload 中安全提取字符串字段。
func payloadString(m map[string]interface{}, key string) string {
	if v, ok := m[key]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}
