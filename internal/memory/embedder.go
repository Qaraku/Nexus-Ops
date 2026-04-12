package memory

import (
	"hash/fnv"
	"math"
	"strings"
	"unicode"
)

// HashEmbedder 使用基于词袋的 FNV-1a 哈希方案实现 Embedder。
// 每个 token 会被哈希到某个维度索引，并按 TF 权重（1/√N）累加贡献。
// 最终向量会进行 L2 归一化，从而在不依赖外部 ML 服务的情况下，
// 仍能对关键词重叠明显的 DevOps 文本提供可用的余弦相似度。
//
// 这就是常说的“hashing trick”：轻量、确定性强，适合关键词密集的运维文本。
// 通过接口抽象，后续可无缝替换为生产级 embedding 服务（如 OpenAI、Cohere）。
type HashEmbedder struct {
	dim int
}

// NewHashEmbedder 创建指定向量维度的嵌入器。
// 维度越大，哈希冲突越少，但存储开销越高。384 作为 DevOps 文本的默认值较均衡。
func NewHashEmbedder(dim int) *HashEmbedder {
	if dim <= 0 {
		dim = 384
	}
	return &HashEmbedder{dim: dim}
}

// Dim 返回向量维度。
func (e *HashEmbedder) Dim() int { return e.dim }

// Embed 将文本转换为归一化的 float32 向量。
// 空文本返回全 0 向量；长度小于 2 的 token 会被过滤。
func (e *HashEmbedder) Embed(text string) []float32 {
	vec := make([]float32, e.dim)
	tokens := tokenize(text)
	if len(tokens) == 0 {
		return vec
	}

	// 按 1/√N 赋权，减弱文本长度差异对相似度的影响。
	weight := float32(1.0 / math.Sqrt(float64(len(tokens))))
	for _, tok := range tokens {
		h := fnv.New32a()
		// 对内存字节切片写入哈希不会返回错误，这里忽略返回值。
		h.Write([]byte(tok))
		idx := int(h.Sum32()) % e.dim
		vec[idx] += weight
	}

	// 做 L2 归一化后，余弦相似度可退化为点积，计算更稳定。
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

// tokenize 将文本拆分为小写 token，并过滤长度小于 2 的 token。
// 标点与空白符都视为分隔符。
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
