// Package memory 提供可选的向量化记录存储能力。
//
// 该模块可持久化任务输出与元数据，并支持基于历史记录的相似度检索。
//
// 架构：
//   - Embedder：将文本转换为稠密向量（本地默认 HashEmbedder，也可替换远程 embedding 服务）。
//   - Store：负责向量记录的持久化与检索。当前提供两种实现：
//     VectorStore（Qdrant 后端）与 LocalStore（内存实现，便于测试）。
package memory

import (
	"context"
	"crypto/rand"
	"fmt"
	"math"
	"time"
)

// Embedder 将文本转换为稠密向量表示。
// 实现必须满足确定性（相同输入得到相同输出），
// 且返回向量维度必须严格等于 Dim()。
type Embedder interface {
	// Embed 将文本转换为长度为 Dim() 的 float32 向量。
	Embed(text string) []float32

	// Dim 返回 embedding 空间维度。
	Dim() int
}

// Record 表示一条存储记录。
// 它包含任务输入/输出文本、元数据，以及检索结果中的相似度分值。
type Record struct {
	ID         string
	Text       string    // 合并后的输入与输出文本
	WorkflowID string    // 产生该记录的工作流 ID
	ExecutorID string    // 产生该记录的执行器 ID
	TaskID     string    // 工作流中的任务 ID
	Tool       string    // 生成该结果所使用的工具
	CreatedAt  time.Time // 记录创建时间
	Score      float32   // 余弦相似度（仅在检索结果中填充）
}

// Store 是记忆后端接口。
// 实现必须支持并发安全调用。
type Store interface {
	// Save 持久化一条记录及其向量表示。
	Save(ctx context.Context, rec Record) error

	// Search 根据给定文本检索最相似的历史记录。
	// 返回最多 limit 条结果，按相似度降序排列，
	// 并按最小相似度阈值进行过滤。
	Search(ctx context.Context, text string, limit int) ([]Record, error)

	// Close 释放存储实现持有的资源。
	Close() error
}

// CosineSimilarity 计算两个向量的余弦相似度。
// 若任一向量模长为 0，则返回 0。
func CosineSimilarity(a, b []float32) float32 {
	if len(a) != len(b) {
		return 0
	}
	var dot, normA, normB float32
	for i := range a {
		dot += a[i] * b[i]
		normA += a[i] * a[i]
		normB += b[i] * b[i]
	}
	if normA == 0 || normB == 0 {
		return 0
	}
	return dot / float32(math.Sqrt(float64(normA*normB)))
}

// NewUUID 使用 crypto/rand 生成 UUID v4 字符串。
// 适用于 Qdrant 点 ID 与 memory 记录主键。
func NewUUID() string {
	var b [16]byte
	// 保持轻量实现：忽略极低概率的随机源读取错误。
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40 // UUID 版本位：v4
	b[8] = (b[8] & 0x3f) | 0x80 // UUID 变体位：RFC 4122
	return fmt.Sprintf(
		"%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
		b[0], b[1], b[2], b[3],
		b[4], b[5],
		b[6], b[7],
		b[8], b[9],
		b[10], b[11], b[12], b[13], b[14], b[15],
	)
}
