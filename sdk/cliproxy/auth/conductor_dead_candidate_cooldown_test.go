package auth

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"testing"
	"time"

	internallogging "github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// A Claude pool where one credential is in quota cooldown and the others are
// dead (401 or disabled) must still report the quota cooldown, so clients see
// the 429 with its reset time instead of a generic 503 auth_unavailable.
func TestExecuteReportsCooldownWhenOtherCandidatesAreDead(t *testing.T) {
	for _, tc := range []struct {
		name     string
		dead     func(m *Manager, id, model string)
		loadPath bool
	}{
		{name: "unauthorized", dead: markUnauthorized},
		{name: "disabled", dead: func(m *Manager, id, _ string) {
			auth, _ := m.GetByID(id)
			auth.Disabled = true
			auth.Status = StatusDisabled
			_, _ = m.Update(context.Background(), auth)
		}},
		{name: "unauthorized legacy selection", dead: markUnauthorized, loadPath: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := NewManager(nil, nil, nil)
			m.RegisterExecutor(&mockCustomErrorExecutor{identifier: "claude"})
			model := "claude-dead-candidate-" + strconv.Itoa(int(time.Now().UnixNano()))
			quotaID, deadID := model+"-quota", model+"-dead"
			for _, id := range []string{quotaID, deadID} {
				registry.GetGlobalRegistry().RegisterClient(id, "claude", []*registry.ModelInfo{{ID: model}})
				t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
				auth := &Auth{ID: id, Provider: "claude", Status: StatusActive}
				if tc.loadPath {
					// An explicit load limit routes selection through the legacy candidate loop.
					auth.Attributes = map[string]string{AttributeLoadLimit: `{"max_concurrent":5}`}
				}
				if _, err := m.Register(context.Background(), auth); err != nil {
					t.Fatal(err)
				}
			}

			retryDelay := 2 * time.Hour
			reset := strconv.FormatInt(time.Now().Add(retryDelay).Unix(), 10)
			markCtx := internallogging.WithResponseHeadersHolder(context.Background())
			internallogging.SetResponseHeaders(markCtx, http.Header{
				"Anthropic-Ratelimit-Unified-Status":               {"rejected"},
				"Anthropic-Ratelimit-Unified-5h-Status":            {"rejected"},
				"Anthropic-Ratelimit-Unified-5h-Reset":             {reset},
				"Anthropic-Ratelimit-Unified-Representative-Claim": {"five_hour"},
				"Anthropic-Ratelimit-Unified-Reset":                {reset},
			})
			m.MarkResult(markCtx, Result{AuthID: quotaID, Provider: "claude", Model: model, CredentialScope: true, RetryAfter: &retryDelay,
				Error: &Error{Code: ErrorCodeCredentialQuota, HTTPStatus: http.StatusTooManyRequests,
					Message: `{"type":"error","error":{"type":"rate_limit_error","message":"This request would exceed your account's rate limit. Please try again later."}}`}})
			tc.dead(m, deadID, model)

			_, err := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
			var cooldown *modelCooldownError
			if !errors.As(err, &cooldown) {
				t.Fatalf("error = %T %v, want modelCooldownError", err, err)
			}
			headers := cooldown.Headers()
			if got, _ := strconv.Atoi(headers.Get("Retry-After")); got < 7100 || got > 7200 {
				t.Fatalf("Retry-After = %q, want the 2h quota reset", headers.Get("Retry-After"))
			}
			if headers.Get("Anthropic-Ratelimit-Unified-Reset") == "" {
				t.Fatalf("missing Anthropic-Ratelimit-Unified-Reset in %v", headers)
			}
		})
	}
}

func markUnauthorized(m *Manager, id, model string) {
	m.MarkResult(context.Background(), Result{AuthID: id, Provider: "claude", Model: model,
		Error: &Error{Code: "unauthorized", Message: "invalid token", HTTPStatus: http.StatusUnauthorized}})
}
