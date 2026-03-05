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

// QdrantClient is a lightweight REST client for the Qdrant vector database.
// It communicates via Qdrant's HTTP API (default port 6333) and handles
// collection management, point upserts, and similarity search.
type QdrantClient struct {
	baseURL    string
	collection string
	httpClient *http.Client
}

// NewQdrantClient creates a client targeting the given Qdrant REST address
// (host:port) and collection name. The address should NOT include a scheme;
// "http://" is prepended automatically.
func NewQdrantClient(addr, collection string) *QdrantClient {
	return &QdrantClient{
		baseURL:    fmt.Sprintf("http://%s", addr),
		collection: collection,
		httpClient: &http.Client{Timeout: 10 * time.Second},
	}
}

// SetHTTPClient replaces the default HTTP client. Useful for testing
// with httptest servers.
func (c *QdrantClient) SetHTTPClient(client *http.Client) {
	c.httpClient = client
}

// SetBaseURL overrides the base URL. Useful for testing with httptest.
func (c *QdrantClient) SetBaseURL(url string) {
	c.baseURL = url
}

// EnsureCollection creates the vector collection if it doesn't already
// exist. Uses Qdrant's PUT /collections/{name} endpoint with Cosine
// distance metric.
func (c *QdrantClient) EnsureCollection(ctx context.Context, dim int) error {
	url := fmt.Sprintf("%s/collections/%s", c.baseURL, c.collection)

	// Check if collection already exists.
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
		return nil // Collection exists.
	}

	// Create the collection.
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

// Upsert inserts or updates a single point in the collection.
// The id must be a valid UUID string for Qdrant.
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

// SearchResult holds a single search hit from Qdrant.
type SearchResult struct {
	ID      string
	Score   float32
	Payload map[string]interface{}
}

// qdrantSearchResponse matches the JSON shape of Qdrant's /points/search response.
type qdrantSearchResponse struct {
	Result []struct {
		ID      interface{}            `json:"id"`
		Score   float32                `json:"score"`
		Payload map[string]interface{} `json:"payload"`
	} `json:"result"`
}

// Search finds the nearest vectors to the query vector. Results are
// filtered by the given score threshold and limited to limit entries.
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
		results[i] = SearchResult{
			ID:      fmt.Sprint(r.ID),
			Score:   r.Score,
			Payload: r.Payload,
		}
	}

	return results, nil
}
