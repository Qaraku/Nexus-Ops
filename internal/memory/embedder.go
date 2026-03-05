package memory

import (
	"hash/fnv"
	"math"
	"strings"
	"unicode"
)

// HashEmbedder implements Embedder using a bag-of-words approach with
// FNV-1a hashing. Each token is hashed to a dimension index and its
// contribution accumulated with TF-weighting (1/√N). The resulting
// vector is L2-normalized, producing meaningful cosine similarity
// for keyword-overlapping DevOps text without external ML dependencies.
//
// This is the "hashing trick" — a lightweight, deterministic embedding
// method suitable for keyword-rich operational text. The interface
// allows swapping in real embeddings (OpenAI, Cohere) for production.
type HashEmbedder struct {
	dim int
}

// NewHashEmbedder creates an embedder that produces vectors of the
// given dimensionality. A higher dim reduces hash collisions but
// increases storage. 384 is a good default for DevOps text.
func NewHashEmbedder(dim int) *HashEmbedder {
	if dim <= 0 {
		dim = 384
	}
	return &HashEmbedder{dim: dim}
}

// Dim returns the vector dimensionality.
func (e *HashEmbedder) Dim() int { return e.dim }

// Embed converts text into a normalized float32 vector. Empty text
// produces a zero vector. Tokens shorter than 2 characters are ignored.
func (e *HashEmbedder) Embed(text string) []float32 {
	vec := make([]float32, e.dim)
	tokens := tokenize(text)
	if len(tokens) == 0 {
		return vec
	}

	// Weight each token by 1/√N to normalize for document length.
	weight := float32(1.0 / math.Sqrt(float64(len(tokens))))
	for _, tok := range tokens {
		h := fnv.New32a()
		h.Write([]byte(tok))
		idx := int(h.Sum32()) % e.dim
		vec[idx] += weight
	}

	// L2-normalize so CosineSimilarity reduces to dot product.
	var norm float32
	for _, v := range vec {
		norm += v * v
	}
	if norm > 0 {
		norm = float32(math.Sqrt(float64(norm)))
		for i := range vec {
			vec[i] /= norm
		}
	}

	return vec
}

// tokenize splits text into lowercase tokens, filtering out tokens
// shorter than 2 characters. Punctuation and whitespace are delimiters.
func tokenize(text string) []string {
	lower := strings.ToLower(text)
	words := strings.FieldsFunc(lower, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})

	var result []string
	for _, w := range words {
		if len(w) >= 2 {
			result = append(result, w)
		}
	}
	return result
}
