package memory

import (
	"math"
	"testing"
)

func TestHashEmbedder_Dim(t *testing.T) {
	e := NewHashEmbedder(128)
	if e.Dim() != 128 {
		t.Errorf("Dim() = %d, want 128", e.Dim())
	}
}

func TestHashEmbedder_DefaultDim(t *testing.T) {
	e := NewHashEmbedder(0)
	if e.Dim() != 384 {
		t.Errorf("Dim() = %d, want 384 (default)", e.Dim())
	}
}

func TestHashEmbedder_EmptyText(t *testing.T) {
	e := NewHashEmbedder(64)
	vec := e.Embed("")
	if len(vec) != 64 {
		t.Fatalf("len(vec) = %d, want 64", len(vec))
	}
	for i, v := range vec {
		if v != 0 {
			t.Errorf("vec[%d] = %f, want 0 for empty text", i, v)
		}
	}
}

func TestHashEmbedder_Deterministic(t *testing.T) {
	e := NewHashEmbedder(128)
	v1 := e.Embed("check disk space usage")
	v2 := e.Embed("check disk space usage")

	if len(v1) != len(v2) {
		t.Fatalf("vector lengths differ: %d vs %d", len(v1), len(v2))
	}
	for i := range v1 {
		if v1[i] != v2[i] {
			t.Errorf("vec[%d] differs: %f vs %f", i, v1[i], v2[i])
		}
	}
}

func TestHashEmbedder_Normalized(t *testing.T) {
	e := NewHashEmbedder(128)
	vec := e.Embed("check disk space usage and cpu load")

	var norm float64
	for _, v := range vec {
		norm += float64(v) * float64(v)
	}
	norm = math.Sqrt(norm)

	if math.Abs(norm-1.0) > 0.001 {
		t.Errorf("L2 norm = %f, want approx 1.0", norm)
	}
}

func TestHashEmbedder_SimilarTexts(t *testing.T) {
	e := NewHashEmbedder(256)
	v1 := e.Embed("check disk space usage")
	v2 := e.Embed("disk space check and usage report")

	sim := CosineSimilarity(v1, v2)
	if sim < 0.3 {
		t.Errorf("similar texts should have high cosine similarity, got %f", sim)
	}
}

func TestHashEmbedder_DifferentTexts(t *testing.T) {
	e := NewHashEmbedder(256)
	v1 := e.Embed("check disk space usage")
	v2 := e.Embed("quantum physics molecular biology")

	sim := CosineSimilarity(v1, v2)
	if sim > 0.5 {
		t.Errorf("different texts should have low cosine similarity, got %f", sim)
	}
}

func TestHashEmbedder_ShortTokensFiltered(t *testing.T) {
	e := NewHashEmbedder(64)
	v1 := e.Embed("a b c")

	var nonZero int
	for _, v := range v1 {
		if v != 0 {
			nonZero++
		}
	}
	if nonZero != 0 {
		t.Errorf("single-char tokens should be filtered; got %d non-zero dims", nonZero)
	}
}

func TestTokenize(t *testing.T) {
	tests := []struct {
		input string
		want  int
	}{
		{"check disk space", 3},
		{"CPU-usage_report", 3},
		{"a b c d", 0},
		{"hello, world! Go 1.22", 4},
		{"", 0},
	}

	for _, tc := range tests {
		tokens := tokenize(tc.input)
		if len(tokens) != tc.want {
			t.Errorf("tokenize(%q) = %d tokens %v, want %d", tc.input, len(tokens), tokens, tc.want)
		}
	}
}

func TestCosineSimilarity_Identical(t *testing.T) {
	a := []float32{1, 0, 0}
	sim := CosineSimilarity(a, a)
	if math.Abs(float64(sim)-1.0) > 0.001 {
		t.Errorf("identical vectors should have similarity 1.0, got %f", sim)
	}
}

func TestCosineSimilarity_Orthogonal(t *testing.T) {
	a := []float32{1, 0, 0}
	b := []float32{0, 1, 0}
	sim := CosineSimilarity(a, b)
	if math.Abs(float64(sim)) > 0.001 {
		t.Errorf("orthogonal vectors should have similarity 0, got %f", sim)
	}
}

func TestCosineSimilarity_DifferentLengths(t *testing.T) {
	a := []float32{1, 0}
	b := []float32{1, 0, 0}
	sim := CosineSimilarity(a, b)
	if sim != 0 {
		t.Errorf("different-length vectors should return 0, got %f", sim)
	}
}

func TestCosineSimilarity_ZeroVector(t *testing.T) {
	a := []float32{0, 0, 0}
	b := []float32{1, 0, 0}
	sim := CosineSimilarity(a, b)
	if sim != 0 {
		t.Errorf("zero vector should return 0, got %f", sim)
	}
}

func TestNewUUID_Format(t *testing.T) {
	id := NewUUID()
	if len(id) != 36 {
		t.Fatalf("UUID length = %d, want 36", len(id))
	}
	if id[8] != '-' || id[13] != '-' || id[18] != '-' || id[23] != '-' {
		t.Errorf("UUID format invalid: %s", id)
	}
	if id[14] != '4' {
		t.Errorf("UUID version nibble = %c, want '4'", id[14])
	}
}

func TestNewUUID_Unique(t *testing.T) {
	seen := make(map[string]bool)
	for i := 0; i < 1000; i++ {
		id := NewUUID()
		if seen[id] {
			t.Fatalf("duplicate UUID generated: %s", id)
		}
		seen[id] = true
	}
}
