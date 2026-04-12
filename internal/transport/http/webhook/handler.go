// Package webhook 提供 Git Webhook 接入层。
// 它负责验签、解析事件并把触发请求转换为工作流提交。
package webhook

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

const (
	// DefaultPath 是 Git Webhook 的默认路由路径。
	DefaultPath = "/webhooks/git/push"

	defaultMaxBodyBytes = 1 << 20 // 1 MiB
)

var (
	errNilSubmitter = errors.New("webhook: nil submitter")
	errEmptySecret  = errors.New("webhook: empty webhook secret")
)

// WorkflowSubmitter 抽象引擎提交能力，方便测试替身注入。
type WorkflowSubmitter interface {
	SubmitWorkflow(ctx context.Context, yamlData []byte) (string, error)
}

// Config 定义 Webhook 处理器运行参数。
type Config struct {
	Secret        string
	Path          string
	MaxBodyBytes  int64
	SubmitTimeout time.Duration
}

// Handler 负责校验、解析并异步触发调度。
type Handler struct {
	submitter WorkflowSubmitter
	logger    *slog.Logger

	secret        []byte
	maxBodyBytes  int64
	submitTimeout time.Duration
}

// NewHandler 创建 Webhook 处理器。
func NewHandler(submitter WorkflowSubmitter, logger *slog.Logger, cfg Config) (*Handler, error) {
	if submitter == nil {
		return nil, errNilSubmitter
	}
	if strings.TrimSpace(cfg.Secret) == "" {
		return nil, errEmptySecret
	}
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = defaultMaxBodyBytes
	}
	if cfg.SubmitTimeout <= 0 {
		cfg.SubmitTimeout = 10 * time.Second
	}

	return &Handler{
		submitter:     submitter,
		logger:        logger,
		secret:        []byte(cfg.Secret),
		maxBodyBytes:  cfg.MaxBodyBytes,
		submitTimeout: cfg.SubmitTimeout,
	}, nil
}

// HandleGitPush 处理 Git Push Webhook。
// 设计要点：
// 1) 先做签名校验与事件解析；
// 2) 校验通过立即返回 202；
// 3) 后台异步触发 Engine.SubmitWorkflow，避免 Webhook 请求超时。
func (h *Handler) HandleGitPush(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		h.writeJSON(w, http.StatusMethodNotAllowed, map[string]any{
			"error": "method not allowed",
		})
		return
	}

	body, err := h.readRequestBody(r.Body)
	if err != nil {
		h.writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}

	sig := r.Header.Get("X-Hub-Signature-256")
	if !verifyHMACSHA256(body, h.secret, sig) {
		h.writeJSON(w, http.StatusUnauthorized, map[string]any{
			"error": "invalid webhook signature",
		})
		return
	}

	pushEvent, shouldTrigger, err := ParsePushEvent(r.Header, body)
	if err != nil {
		h.writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	if !shouldTrigger {
		h.writeJSON(w, http.StatusAccepted, map[string]any{
			"accepted": false,
			"reason":   "event ignored: not a push event",
		})
		return
	}

	workflowYAML, err := BuildWorkflowYAML(pushEvent)
	if err != nil {
		h.logger.Error("failed to build workflow from webhook payload", "provider", pushEvent.Provider, "repository", pushEvent.Repository, "error", err)
		h.writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to build workflow"})
		return
	}

	// 先响应再异步触发，保证 Git Provider 的请求时延可控。
	h.writeJSON(w, http.StatusAccepted, map[string]any{
		"accepted":   true,
		"provider":   pushEvent.Provider,
		"repository": pushEvent.Repository,
		"branch":     pushEvent.Branch,
	})

	go h.submitAsync(pushEvent, workflowYAML)
}

func (h *Handler) submitAsync(pushEvent PushEvent, workflowYAML []byte) {
	ctx, cancel := context.WithTimeout(context.Background(), h.submitTimeout)
	defer cancel()

	workflowID, err := h.submitter.SubmitWorkflow(ctx, workflowYAML)
	if err != nil {
		// 防御性保护：写库/提交流程错误只记录日志，不影响 HTTP 主流程。
		h.logger.Error("webhook trigger submit failed",
			"provider", pushEvent.Provider,
			"repository", pushEvent.Repository,
			"branch", pushEvent.Branch,
			"error", err,
		)
		return
	}

	h.logger.Info("webhook trigger submitted workflow",
		"provider", pushEvent.Provider,
		"repository", pushEvent.Repository,
		"branch", pushEvent.Branch,
		"workflow_id", workflowID,
	)
}

// readRequestBody 读取并限制请求体大小，防止异常大包占满内存。
func (h *Handler) readRequestBody(body io.ReadCloser) ([]byte, error) {
	defer body.Close()
	limited := io.LimitReader(body, h.maxBodyBytes+1)
	payload, err := io.ReadAll(limited)
	if err != nil {
		return nil, fmt.Errorf("webhook: read request body: %w", err)
	}
	if int64(len(payload)) > h.maxBodyBytes {
		return nil, fmt.Errorf("webhook: request body exceeds max size %d bytes", h.maxBodyBytes)
	}
	if len(payload) == 0 {
		return nil, errors.New("webhook: empty request body")
	}
	return payload, nil
}

// writeJSON 统一输出 JSON 响应。
func (h *Handler) writeJSON(w http.ResponseWriter, statusCode int, payload map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		h.logger.Error("failed to encode webhook response", "status_code", statusCode, "error", err)
	}
}

// verifyHMACSHA256 校验 X-Hub-Signature-256 头与请求体签名是否一致。
func verifyHMACSHA256(body, secret []byte, signatureHeader string) bool {
	signatureHeader = strings.TrimSpace(signatureHeader)
	if !strings.HasPrefix(signatureHeader, "sha256=") {
		return false
	}
	providedHex := strings.TrimPrefix(signatureHeader, "sha256=")
	provided, err := hex.DecodeString(providedHex)
	if err != nil {
		return false
	}

	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write(body)
	expected := mac.Sum(nil)
	return hmac.Equal(provided, expected)
}
