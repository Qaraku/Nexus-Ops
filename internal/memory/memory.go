// Package memory provides the RAG (Retrieval-Augmented Generation) layer
// for the agent reasoning loop. It stores embeddings of past task results
// and retrieves similar records to give agents contextual knowledge.
//
// Architecture:
//   - Embedder: converts text to dense vectors (HashEmbedder for local use,
//     pluggable interface for OpenAI/Cohere in production).
//   - Store: persists and searches vector records. Two implementations:
//     VectorStore (Qdrant-backed) and LocalStore (in-memory, for tests).
//   - Integration: agents call Search during THINK (recall) and Save
//     during REFLECT (remember) to build contextual memory over time.
package memory

import (
	"context"
	"crypto/rand"
	"fmt"
	"math"
	"time"
)

// Embedder converts text into a dense vector representation.
// Implementations must be deterministic (same input → same output)
// and return vectors of exactly Dim() dimensions.
type Embedder interface {
	// Embed converts text into a float32 vector of length Dim().
	Embed(text string) []float32

	// Dim returns the dimensionality of the embedding space.
	Dim() int
}

// Record represents a single memory entry. It captures a task's
// prompt, output, metadata, and (on search results) a relevance score.
type Record struct {
	ID         string
	Text       string    // Combined prompt + output text
	WorkflowID string    // Workflow that produced this record
	AgentID    string    // Agent that produced this record
	TaskID     string    // Task within the workflow
	Tool       string    // Tool used to produce the result
	CreatedAt  time.Time // When the record was created
	Score      float32   // Cosine similarity (populated on search results only)
}

// Store is the interface for the agent memory backend.
// Implementations must be safe for concurrent use.
type Store interface {
	// Save persists a record with its embedding to the vector database.
	Save(ctx context.Context, rec Record) error

	// Search finds the most similar records to the given text.
	// Returns up to limit results sorted by descending similarity,
	// filtered by a minimum similarity threshold.
	Search(ctx context.Context, text string, limit int) ([]Record, error)

	// Close releases any resources held by the store.
	Close() error
}

// CosineSimilarity computes the cosine similarity between two vectors.
// Returns 0 if either vector has zero magnitude.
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

// NewUUID generates a random UUID v4 string using crypto/rand.
// Suitable for Qdrant point IDs and memory record identifiers.
func NewUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant 10
	return fmt.Sprintf(
		"%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
		b[0], b[1], b[2], b[3],
		b[4], b[5],
		b[6], b[7],
		b[8], b[9],
		b[10], b[11], b[12], b[13], b[14], b[15],
	)
}
