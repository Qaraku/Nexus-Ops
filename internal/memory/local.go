package memory

import (
	"context"
	"sort"
	"sync"
)

// LocalStore 使用内存切片实现 Store，并通过暴力遍历计算余弦相似度。
// 它主要用于两类场景：
//   - 测试：无需启动 Qdrant，行为稳定且可复现。
//   - 降级：当 Qdrant 不可用时提供兜底能力。
//
// 所有方法都支持并发安全调用。
type LocalStore struct {
	embedder  Embedder
	threshold float32

	mu      sync.RWMutex
	records []storedRecord
}

// storedRecord 将原始记录与其预计算向量绑定在一起。
type storedRecord struct {
	Record
	vector []float32
}

// NewLocalStore 使用指定 embedder 创建内存存储。
// 相似度阈值默认 0.3，与 VectorStore 的默认行为保持一致。
func NewLocalStore(embedder Embedder) *LocalStore {
	return &LocalStore{
		embedder:  embedder,
		threshold: 0.3,
	}
}

// Save 对记录文本做向量化，并追加到内存切片。
func (s *LocalStore) Save(_ context.Context, rec Record) error {
	vec := s.embedder.Embed(rec.Text)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, storedRecord{Record: rec, vector: vec})
	return nil
}

// Search 计算查询向量与全部存量记录的余弦相似度。
// 返回相似度不低于阈值的结果，按分值降序排列，并最多返回 limit 条。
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
		// 仅保留高于阈值的命中，减少噪声结果。
		if sim >= s.threshold {
			r := sr.Record
			r.Score = sim
			hits = append(hits, scored{Record: r, score: sim})
		}
	}

	// 按相似度分值降序排列。
	sort.Slice(hits, func(i, j int) bool {
		return hits[i].score > hits[j].score
	})

	// 调用方应传入正数 limit；此处按上限裁剪返回结果。
	if len(hits) > limit {
		hits = hits[:limit]
	}

	results := make([]Record, len(hits))
	for i, h := range hits {
		results[i] = h.Record
	}
	return results, nil
}

// Close 对 LocalStore 无实际操作（no-op）。
func (s *LocalStore) Close() error { return nil }

// Len 返回当前记录数量，主要用于测试断言。
func (s *LocalStore) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.records)
}
