// Package webhook 定义 Git Push 事件解析与工作流 YAML 组装逻辑。
package webhook

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

var workflowNameSanitizer = regexp.MustCompile(`[^a-zA-Z0-9_-]+`)

// PushEvent 是 Git Push 事件的统一领域对象。
type PushEvent struct {
	Provider      string
	Repository    string
	Branch        string
	CommitSHA     string
	CommitMessage string
	CommitCount   int
}

// githubPushPayload 对应 GitHub Push 事件原始 JSON。
type githubPushPayload struct {
	Ref        string `json:"ref"`
	After      string `json:"after"`
	Repository struct {
		Name string `json:"name"`
	} `json:"repository"`
	HeadCommit struct {
		ID      string `json:"id"`
		Message string `json:"message"`
	} `json:"head_commit"`
	Commits []struct {
		ID      string `json:"id"`
		Message string `json:"message"`
	} `json:"commits"`
}

// gitlabPushPayload 对应 GitLab Push Hook 原始 JSON。
type gitlabPushPayload struct {
	Ref         string `json:"ref"`
	CheckoutSHA string `json:"checkout_sha"`
	Project     struct {
		Name string `json:"name"`
	} `json:"project"`
	Commits []struct {
		ID      string `json:"id"`
		Message string `json:"message"`
	} `json:"commits"`
}

// ParsePushEvent 根据 Provider Header 解析 Push 事件。
// shouldTrigger=false 表示事件合法但无需触发（如 ping 或 merge request event）。
func ParsePushEvent(headers http.Header, body []byte) (event PushEvent, shouldTrigger bool, err error) {
	githubEvent := strings.TrimSpace(headers.Get("X-GitHub-Event"))
	if githubEvent != "" {
		if githubEvent != "push" {
			return PushEvent{}, false, nil
		}
		ev, parseErr := parseGitHubPush(body)
		if parseErr != nil {
			return PushEvent{}, false, parseErr
		}
		return ev, true, nil
	}

	gitlabEvent := strings.TrimSpace(headers.Get("X-Gitlab-Event"))
	if gitlabEvent != "" {
		if !strings.EqualFold(gitlabEvent, "Push Hook") {
			return PushEvent{}, false, nil
		}
		ev, parseErr := parseGitLabPush(body)
		if parseErr != nil {
			return PushEvent{}, false, parseErr
		}
		return ev, true, nil
	}

	return PushEvent{}, false, errors.New("webhook: unsupported provider headers")
}

// parseGitHubPush 解析 GitHub Push 负载并转换为统一 PushEvent。
func parseGitHubPush(body []byte) (PushEvent, error) {
	var payload githubPushPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		return PushEvent{}, fmt.Errorf("webhook: parse github push payload: %w", err)
	}

	repo := strings.TrimSpace(payload.Repository.Name)
	if repo == "" {
		return PushEvent{}, errors.New("webhook: github payload missing repository name")
	}

	branch := normalizeBranch(payload.Ref)
	if branch == "" {
		return PushEvent{}, errors.New("webhook: github payload missing branch ref")
	}

	commitSHA := firstNonEmpty(payload.After, payload.HeadCommit.ID)
	commitMsg := strings.TrimSpace(payload.HeadCommit.Message)
	if commitMsg == "" && len(payload.Commits) > 0 {
		commitMsg = strings.TrimSpace(payload.Commits[len(payload.Commits)-1].Message)
	}

	return PushEvent{
		Provider:      "github",
		Repository:    repo,
		Branch:        branch,
		CommitSHA:     commitSHA,
		CommitMessage: commitMsg,
		CommitCount:   len(payload.Commits),
	}, nil
}

// parseGitLabPush 解析 GitLab Push 负载并转换为统一 PushEvent。
func parseGitLabPush(body []byte) (PushEvent, error) {
	var payload gitlabPushPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		return PushEvent{}, fmt.Errorf("webhook: parse gitlab push payload: %w", err)
	}

	repo := strings.TrimSpace(payload.Project.Name)
	if repo == "" {
		return PushEvent{}, errors.New("webhook: gitlab payload missing project name")
	}

	branch := normalizeBranch(payload.Ref)
	if branch == "" {
		return PushEvent{}, errors.New("webhook: gitlab payload missing branch ref")
	}

	commitSHA := strings.TrimSpace(payload.CheckoutSHA)
	commitMsg := ""
	if len(payload.Commits) > 0 {
		last := payload.Commits[len(payload.Commits)-1]
		if commitSHA == "" {
			commitSHA = strings.TrimSpace(last.ID)
		}
		commitMsg = strings.TrimSpace(last.Message)
	}

	return PushEvent{
		Provider:      "gitlab",
		Repository:    repo,
		Branch:        branch,
		CommitSHA:     commitSHA,
		CommitMessage: commitMsg,
		CommitCount:   len(payload.Commits),
	}, nil
}

// BuildWorkflowYAML 将 PushEvent 转换为可提交给引擎的 Workflow YAML。
// 这里把 webhook 元数据放在 payload 中，便于后续任务链读取扩展。
func BuildWorkflowYAML(event PushEvent) ([]byte, error) {
	if strings.TrimSpace(event.Repository) == "" {
		return nil, errors.New("webhook: repository is required")
	}
	if strings.TrimSpace(event.Branch) == "" {
		return nil, errors.New("webhook: branch is required")
	}

	type workflowTask struct {
		ID      string         `yaml:"id"`
		Type    string         `yaml:"type"`
		Payload map[string]any `yaml:"payload"`
	}
	type workflowDef struct {
		Name  string         `yaml:"name"`
		Tasks []workflowTask `yaml:"tasks"`
	}

	name := fmt.Sprintf("webhook-%s-%s", sanitizeWorkflowName(event.Repository), sanitizeWorkflowName(event.Branch))
	def := workflowDef{
		Name: name,
		Tasks: []workflowTask{
			{
				ID:   "webhook-dispatch",
				Type: "shell",
				Payload: map[string]any{
					"command":        "echo webhook push accepted",
					"provider":       event.Provider,
					"repository":     event.Repository,
					"branch":         event.Branch,
					"commit_sha":     event.CommitSHA,
					"commit_message": event.CommitMessage,
					"commit_count":   event.CommitCount,
					"trigger_source": "git_webhook",
				},
			},
		},
	}

	data, err := yaml.Marshal(def)
	if err != nil {
		return nil, fmt.Errorf("webhook: marshal workflow yaml: %w", err)
	}
	return data, nil
}

// normalizeBranch 统一分支表示，去除 refs/heads/ 前缀。
func normalizeBranch(ref string) string {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return ""
	}
	if strings.HasPrefix(ref, "refs/heads/") {
		return strings.TrimPrefix(ref, "refs/heads/")
	}
	return ref
}

// firstNonEmpty 返回第一个非空字符串。
func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

// sanitizeWorkflowName 清理非法字符，生成稳定的工作流名称片段。
func sanitizeWorkflowName(name string) string {
	cleaned := workflowNameSanitizer.ReplaceAllString(strings.TrimSpace(name), "-")
	cleaned = strings.Trim(cleaned, "-")
	if cleaned == "" {
		return "unknown"
	}
	return strings.ToLower(cleaned)
}
