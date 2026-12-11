package auth

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// cloudflare524Page is the shape Opendesign returns when an eco-model request
// waits in its upstream queue past Cloudflare's ~125s origin timeout.
const cloudflare524Page = `<!DOCTYPE html><html><head><title>open-design.ai | 524: A timeout occurred</title></head><body>Error code 524</body></html>`

// cloudflareTimeoutOnceExecutor fails the first call with a Cloudflare 524 and
// succeeds afterwards.
type cloudflareTimeoutOnceExecutor struct {
	id    string
	calls atomic.Int32
}

func (e *cloudflareTimeoutOnceExecutor) Identifier() string { return e.id }

func (e *cloudflareTimeoutOnceExecutor) Execute(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	if e.calls.Add(1) == 1 {
		return cliproxyexecutor.Response{}, &Error{HTTPStatus: 524, Message: cloudflare524Page}
	}
	return cliproxyexecutor.Response{Payload: []byte(`{"ok":true}`)}, nil
}

func (e *cloudflareTimeoutOnceExecutor) ExecuteStream(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	if e.calls.Add(1) == 1 {
		return nil, &Error{HTTPStatus: 524, Message: cloudflare524Page}
	}
	chunks := make(chan cliproxyexecutor.StreamChunk, 1)
	chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"ok":true}`)}
	close(chunks)
	return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
}

func (e *cloudflareTimeoutOnceExecutor) Refresh(_ context.Context, auth *Auth) (*Auth, error) {
	return auth, nil
}

func (e *cloudflareTimeoutOnceExecutor) CountTokens(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return cliproxyexecutor.Response{}, nil
}

func (e *cloudflareTimeoutOnceExecutor) HttpRequest(context.Context, *Auth, *http.Request) (*http.Response, error) {
	return nil, nil
}

func TestManager_ShouldRetryAfterError_RetriesCloudflareOriginErrors(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(1, 0, 0)
	model := "cf-origin-" + uuid.NewString()
	registry.GetGlobalRegistry().RegisterClient("cf-origin-auth", "codex", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient("cf-origin-auth") })
	if _, errRegister := m.Register(context.Background(), &Auth{ID: "cf-origin-auth", Provider: "codex"}); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	for _, status := range []int{520, 521, 522, 523, 524, 525, 526} {
		wait, shouldRetry := m.shouldRetryAfterError(&Error{HTTPStatus: status, Message: cloudflare524Page}, 0, []string{"codex"}, model, 0)
		if !shouldRetry || wait != 0 {
			t.Fatalf("status %d retry = (%v, %t), want (0, true)", status, wait, shouldRetry)
		}
	}
}

// A 524 cools the credential's model for the short origin-timeout cooldown. The next round
// must wait for it when the wait fits max-retry-interval, instead of surfacing
// the error to the client.
func TestManager_ShouldRetryAfterError_WaitsOutCloudflareTimeoutCooldown(t *testing.T) {
	previousDisableCooling := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(previousDisableCooling) })

	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(3, 2*time.Minute, 0)
	authID := "cf-timeout-" + uuid.NewString()
	model := "eco-" + authID
	registry.GetGlobalRegistry().RegisterClient(authID, "codex", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(authID) })
	if _, errRegister := m.Register(context.Background(), &Auth{ID: authID, Provider: "codex", Status: StatusActive}); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}
	timeoutErr := &Error{HTTPStatus: 524, Message: cloudflare524Page}
	m.MarkResult(context.Background(), Result{AuthID: authID, Provider: "codex", Model: model, Success: false, Error: timeoutErr})

	wait, shouldRetry := m.shouldRetryAfterError(timeoutErr, 0, []string{"codex"}, model, 2*time.Minute)
	if !shouldRetry {
		t.Fatalf("shouldRetry = false after 524, want a waited retry round")
	}
	if wait <= 0 || wait > originTimeoutCooldown {
		t.Fatalf("wait = %v, want (0, %v]", wait, originTimeoutCooldown)
	}
}

func TestManager_CloudflareTimeoutRetriesBeforeReachingClient(t *testing.T) {
	previousDisableCooling := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(previousDisableCooling) })

	tests := []struct {
		name    string
		execute func(*Manager, cliproxyexecutor.Request) error
	}{
		{
			name: "nonstream",
			execute: func(m *Manager, req cliproxyexecutor.Request) error {
				_, errExecute := m.Execute(context.Background(), []string{"opendesign"}, req, cliproxyexecutor.Options{})
				return errExecute
			},
		},
		{
			name: "stream",
			execute: func(m *Manager, req cliproxyexecutor.Request) error {
				result, errExecute := m.ExecuteStream(context.Background(), []string{"opendesign"}, req, cliproxyexecutor.Options{Stream: true})
				if errExecute != nil {
					return errExecute
				}
				for chunk := range result.Chunks {
					if chunk.Err != nil {
						return chunk.Err
					}
				}
				return nil
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := NewManager(nil, nil, nil)
			m.SetRetryConfig(1, 0, 0)
			executor := &cloudflareTimeoutOnceExecutor{id: "opendesign"}
			m.RegisterExecutor(executor)
			authID := uuid.NewString()
			model := "deepseek-eco-" + authID
			// Cooling is disabled so the retry round runs without a real-time wait.
			auth := &Auth{ID: authID, Provider: "opendesign", Metadata: map[string]any{"disable_cooling": true}}
			registry.GetGlobalRegistry().RegisterClient(authID, "opendesign", []*registry.ModelInfo{{ID: model}})
			t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(authID) })
			if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
				t.Fatalf("register auth: %v", errRegister)
			}

			if errExecute := tc.execute(m, cliproxyexecutor.Request{Model: model}); errExecute != nil {
				t.Fatalf("execute error = %v, want 524 retried to success", errExecute)
			}
			if got := executor.calls.Load(); got != 2 {
				t.Fatalf("executor calls = %d, want the 524 attempt plus one retry", got)
			}
		})
	}
}
