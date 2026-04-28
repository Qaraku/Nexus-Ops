package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

type stubSubmitter struct {
	delay time.Duration
	err   error

	mu    sync.Mutex
	calls int

	payloads chan []byte
}

func newStubSubmitter() *stubSubmitter {
	return &stubSubmitter{payloads: make(chan []byte, 8)}
}

func (s *stubSubmitter) SubmitWorkflow(ctx context.Context, yamlData []byte) (string, error) {
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}

	s.mu.Lock()
	s.calls++
	s.mu.Unlock()

	copied := make([]byte, len(yamlData))
	copy(copied, yamlData)
	select {
	case s.payloads <- copied:
	default:
	}

	if s.err != nil {
		return "", s.err
	}
	return "wf-test", nil
}

func (s *stubSubmitter) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func TestHandleGitHubPushAcceptedAndAsyncSubmit(t *testing.T) {
	submitter := newStubSubmitter()
	submitter.delay = 300 * time.Millisecond

	h, err := NewHandler(submitter, slog.New(slog.NewTextHandler(io.Discard, nil)), Config{
		Secret:        "webhook-secret",
		SubmitTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewHandler() error: %v", err)
	}

	body := []byte(`{
		"ref":"refs/heads/main",
		"after":"abc123",
		"repository":{"name":"nexus-ops"},
		"head_commit":{"id":"abc123","message":"fix: improve webhook"},
		"commits":[{"id":"abc123","message":"fix: improve webhook"}]
	}`)

	req := httptest.NewRequest(http.MethodPost, DefaultPath, bytes.NewReader(body))
	req.Header.Set("X-GitHub-Event", "push")
	req.Header.Set("X-Hub-Signature-256", signBody(body, "webhook-secret"))

	rr := httptest.NewRecorder()
	start := time.Now()
	h.HandleGitPush(rr, req)
	elapsed := time.Since(start)

	if rr.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", rr.Code, http.StatusAccepted)
	}
	if elapsed >= 120*time.Millisecond {
		t.Fatalf("handler should respond quickly, elapsed=%s", elapsed)
	}

	select {
	case workflowYAML := <-submitter.payloads:
		// 校验异步提交的工作流负载是否携带正确上下文。
		assertWorkflowPayload(t, workflowYAML, "github", "nexus-ops", "main", "abc123")
	case <-time.After(2 * time.Second):
		t.Fatal("expected async SubmitWorkflow call")
	}
}

func TestHandleInvalidSignatureRejected(t *testing.T) {
	submitter := newStubSubmitter()
	h, err := NewHandler(submitter, slog.New(slog.NewTextHandler(io.Discard, nil)), Config{Secret: "webhook-secret"})
	if err != nil {
		t.Fatalf("NewHandler() error: %v", err)
	}

	body := []byte(`{"ref":"refs/heads/main","repository":{"name":"nexus-ops"}}`)
	req := httptest.NewRequest(http.MethodPost, DefaultPath, bytes.NewReader(body))
	req.Header.Set("X-GitHub-Event", "push")
	req.Header.Set("X-Hub-Signature-256", "sha256=deadbeef")

	rr := httptest.NewRecorder()
	h.HandleGitPush(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", rr.Code, http.StatusUnauthorized)
	}
	if submitter.Calls() != 0 {
		t.Fatalf("submit calls = %d, want 0", submitter.Calls())
	}
}

func TestHandleNonPushEventIgnored(t *testing.T) {
	submitter := newStubSubmitter()
	h, err := NewHandler(submitter, slog.New(slog.NewTextHandler(io.Discard, nil)), Config{Secret: "webhook-secret"})
	if err != nil {
		t.Fatalf("NewHandler() error: %v", err)
	}

	body := []byte(`{"zen":"keep it logically awesome"}`)
	req := httptest.NewRequest(http.MethodPost, DefaultPath, bytes.NewReader(body))
	req.Header.Set("X-GitHub-Event", "ping")
	req.Header.Set("X-Hub-Signature-256", signBody(body, "webhook-secret"))

	rr := httptest.NewRecorder()
	h.HandleGitPush(rr, req)

	if rr.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", rr.Code, http.StatusAccepted)
	}
	if submitter.Calls() != 0 {
		t.Fatalf("submit calls = %d, want 0", submitter.Calls())
	}
}

func TestHandleGitLabPushAccepted(t *testing.T) {
	submitter := newStubSubmitter()
	h, err := NewHandler(submitter, slog.New(slog.NewTextHandler(io.Discard, nil)), Config{
		Secret:        "webhook-secret",
		SubmitTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewHandler() error: %v", err)
	}

	body := []byte(`{
		"ref":"refs/heads/release/v1",
		"checkout_sha":"ff11aa",
		"project":{"name":"nexus-ops"},
		"commits":[{"id":"ff11aa","message":"release: v1"}]
	}`)

	req := httptest.NewRequest(http.MethodPost, DefaultPath, bytes.NewReader(body))
	req.Header.Set("X-Gitlab-Event", "Push Hook")
	req.Header.Set("X-Hub-Signature-256", signBody(body, "webhook-secret"))

	rr := httptest.NewRecorder()
	h.HandleGitPush(rr, req)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", rr.Code, http.StatusAccepted)
	}

	select {
	case workflowYAML := <-submitter.payloads:
		// GitLab 事件也应被标准化为统一 payload 结构。
		assertWorkflowPayload(t, workflowYAML, "gitlab", "nexus-ops", "release/v1", "ff11aa")
	case <-time.After(2 * time.Second):
		t.Fatal("expected async SubmitWorkflow call")
	}
}

func TestParsePushEvent_UnsupportedHeaders(t *testing.T) {
	_, _, err := ParsePushEvent(http.Header{}, []byte(`{}`))
	if err == nil {
		t.Fatal("expected error for unsupported provider headers")
	}
}

func signBody(body []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func assertWorkflowPayload(t *testing.T, workflowYAML []byte, provider, repo, branch, commitSHA string) {
	t.Helper()

	var parsed map[string]any
	if err := yaml.Unmarshal(workflowYAML, &parsed); err != nil {
		t.Fatalf("unmarshal workflow yaml: %v", err)
	}
	tasks, ok := parsed["tasks"].([]any)
	if !ok || len(tasks) == 0 {
		t.Fatalf("expected workflow tasks in yaml, got: %s", string(workflowYAML))
	}
	task, ok := tasks[0].(map[string]any)
	if !ok {
		t.Fatalf("invalid task entry type in yaml: %s", string(workflowYAML))
	}
	script, ok := task["script"].(string)
	if !ok {
		t.Fatalf("missing script in task: %s", string(workflowYAML))
	}

	if !strings.Contains(script, "webhook push accepted") {
		t.Fatalf("script = %q, want contains %q", script, "webhook push accepted")
	}
	if !strings.Contains(script, repo) {
		t.Fatalf("script = %q, want contains repo %q", script, repo)
	}
}
