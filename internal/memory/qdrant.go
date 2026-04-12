package memory

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// QdrantClient 是面向 Qdrant 向量数据库的轻量 REST 客户端。
// 它通过 HTTP API（默认端口 6333）完成集合管理、点位 upsert 与相似度检索。
type QdrantClient struct {
	baseURL    string
	collection string
	httpClient *http.Client
}

// NewQdrantClient 创建客户端，目标为给定 Qdrant REST 地址（host:port）与集合名。
// addr 不应包含协议头；函数会自动补上 "http://"。
func NewQdrantClient(addr, collection string) *QdrantClient {
	return &QdrantClient{
		baseURL:    fmt.Sprintf("http://%s", addr),
		collection: collection,
		httpClient: &http.Client{Timeout: 10 * time.Second},
	}
}

// SetHTTPClient 替换默认 HTTP 客户端，常用于 httptest 场景。
func (c *QdrantClient) SetHTTPClient(client *http.Client) {
	c.httpClient = client
}

// SetBaseURL 覆盖基础地址，常用于测试环境。
func (c *QdrantClient) SetBaseURL(url string) {
	c.baseURL = url
}

// EnsureCollection 确保目标向量集合存在。
// 若集合不存在则调用 Qdrant PUT /collections/{name} 创建，距离度量使用 Cosine。
func (c *QdrantClient) EnsureCollection(ctx context.Context, dim int) error {
	url := fmt.Sprintf("%s/collections/%s", c.baseURL, c.collection)

	// 先探测集合是否已存在。
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return fmt.Errorf("qdrant: build request: %w", err)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("qdrant: check collection: %w", err)
	}
	resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		return nil // 集合已存在。
	}

	// 约定：除 200 外都按“需要创建”处理，兼容首次启动时的 404 场景。
	// 创建集合。
	body := map[string]interface{}{
		"vectors": map[string]interface{}{
			"size":     dim,
			"distance": "Cosine",
		},
	}
	data, _ := json.Marshal(body)

	req, err = http.NewRequestWithContext(ctx, http.MethodPut, url, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("qdrant: build create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err = c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("qdrant: create collection: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("qdrant: create collection: status %d: %s", resp.StatusCode, respBody)
	}

	return nil
}

// Upsert 向集合写入或更新单个点位。
// id 应为 Qdrant 可接受的 UUID 字符串。
func (c *QdrantClient) Upsert(ctx context.Context, id string, vector []float32, payload map[string]interface{}) error {
	url := fmt.Sprintf("%s/collections/%s/points", c.baseURL, c.collection)
	body := map[string]interface{}{
		"points": []map[string]interface{}{
			{
				"id":      id,
				"vector":  vector,
				"payload": payload,
			},
		},
	}
	data, _ := json.Marshal(body)

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("qdrant: build upsert request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("qdrant: upsert: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("qdrant: upsert: status %d: %s", resp.StatusCode, respBody)
	}

	return nil
}

// SearchResult 表示一条来自 Qdrant 的检索命中。
type SearchResult struct {
	ID      string
	Score   float32
	Payload map[string]interface{}
}

// qdrantSearchResponse 对应 Qdrant /points/search 的响应 JSON 结构。
type qdrantSearchResponse struct {
	Result []struct {
		ID      interface{}            `json:"id"`
		Score   float32                `json:"score"`
		Payload map[string]interface{} `json:"payload"`
	} `json:"result"`
}

// Search 根据查询向量检索最近邻结果。
// 返回值会按 score_threshold 过滤，并限制为最多 limit 条。
func (c *QdrantClient) Search(ctx context.Context, vector []float32, limit int, threshold float32) ([]SearchResult, error) {
	url := fmt.Sprintf("%s/collections/%s/points/search", c.baseURL, c.collection)
	body := map[string]interface{}{
		"vector":          vector,
		"limit":           limit,
		"with_payload":    true,
		"score_threshold": threshold,
	}
	data, _ := json.Marshal(body)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("qdrant: build search request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("qdrant: search: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("qdrant: search: status %d: %s", resp.StatusCode, respBody)
	}

	var sr qdrantSearchResponse
	if err := json.NewDecoder(resp.Body).Decode(&sr); err != nil {
		return nil, fmt.Errorf("qdrant: decode search response: %w", err)
	}

	results := make([]SearchResult, len(sr.Result))
	for i, r := range sr.Result {
		// 统一将 Qdrant 返回的任意 ID 类型转为字符串，简化上层处理。
		results[i] = SearchResult{
			ID:      fmt.Sprint(r.ID),
			Score:   r.Score,
			Payload: r.Payload,
		}
	}

	return results, nil
}
