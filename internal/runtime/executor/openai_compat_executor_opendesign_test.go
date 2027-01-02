package executor

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

func TestOpenAICompatExecutor_OpenDesignWorkspaceHeader(t *testing.T) {
	var gotWorkspaceHeader string
	var gotAuthHeader string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotWorkspaceHeader = r.Header.Get("x-vela-workspace-id")
		gotAuthHeader = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"chatcmpl-1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer srv.Close()

	cfg := &config.Config{}
	exec := NewOpenAICompatExecutor("opendesign", cfg)
	auth := &cliproxyauth.Auth{
		ID:       "opendesign-user-ws-formula.json",
		Provider: "opendesign",
		Attributes: map[string]string{
			"base_url":     srv.URL,
			"api_key":      "sk-amr-runtime-key",
			"workspace_id": "ws-formula",
		},
	}

	// Client attempts to spoof a different workspace header; executor must enforce the credential's workspace_id.
	opts := cliproxyexecutor.Options{
		Headers: http.Header{
			"X-Vela-Workspace-Id": []string{"ws-spoofed"},
		},
	}
	req := cliproxyexecutor.Request{
		Model:   "glm-5.3-flash",
		Payload: []byte(`{"model":"glm-5.3-flash","messages":[{"role":"user","content":"hi"}]}`),
	}
	if _, err := exec.Execute(context.Background(), auth, req, opts); err != nil {
		t.Fatalf("Execute error = %v", err)
	}
	if gotWorkspaceHeader != "ws-formula" {
		t.Fatalf("x-vela-workspace-id = %q, want %q", gotWorkspaceHeader, "ws-formula")
	}
	if gotAuthHeader != "Bearer sk-amr-runtime-key" {
		t.Fatalf("Authorization = %q, want runtime key", gotAuthHeader)
	}

	// PrepareRequest path must also set x-vela-workspace-id.
	httpReq, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/models", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := exec.PrepareRequest(httpReq, auth); err != nil {
		t.Fatalf("PrepareRequest error = %v", err)
	}
	if got := httpReq.Header.Get("x-vela-workspace-id"); got != "ws-formula" {
		t.Fatalf("PrepareRequest x-vela-workspace-id = %q, want %q", got, "ws-formula")
	}

	// Legacy credential without workspace_id must strip caller-supplied x-vela-workspace-id.
	legacyAuth := &cliproxyauth.Auth{
		ID:       "opendesign-legacy.json",
		Provider: "opendesign",
		Attributes: map[string]string{
			"base_url": srv.URL,
			"api_key":  "sk-amr-runtime-key",
		},
	}
	legacyReq, err := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+"/chat/completions", nil)
	if err != nil {
		t.Fatal(err)
	}
	legacyReq.Header.Set("X-Vela-Workspace-Id", "ws-spoofed")
	legacyReq.Header["x-vela-workspace-id"] = []string{"ws-spoofed-lower"}
	if err := exec.PrepareRequest(legacyReq, legacyAuth); err != nil {
		t.Fatalf("PrepareRequest legacy error = %v", err)
	}
	for k := range legacyReq.Header {
		if k == "x-vela-workspace-id" || k == "X-Vela-Workspace-Id" {
			t.Fatalf("legacy PrepareRequest kept workspace header %q = %v, want stripped", k, legacyReq.Header[k])
		}
	}
}

func TestOpenAICompatRetryAfter_OpenDesignTierLimitExceeded(t *testing.T) {
	now := time.Date(2027, 1, 2, 18, 8, 25, 0, time.UTC)
	body := []byte(`{"error":{"code":"tier_limit_exceeded","message":"membership rpm limit exceeded: 2/1 resets 2027-01-02T18:09:00Z","details":{"current":2,"limit":1,"limit_kind":"rpm","reset_after_sec":35,"reset_at":"2027-01-02T18:09:00Z"}}}`)
	got := openAICompatRetryAfter(http.StatusTooManyRequests, nil, body, now)
	if got == nil || *got != 35*time.Second {
		t.Fatalf("openAICompatRetryAfter() = %v, want 35s", got)
	}

	fallbackBody := []byte(`{"error":{"code":"tier_limit_exceeded","message":"membership rpm limit exceeded","details":{"limit_kind":"rpm","reset_after_sec":18}}}`)
	gotFallback := openAICompatRetryAfter(http.StatusTooManyRequests, nil, fallbackBody, now)
	if gotFallback == nil || *gotFallback != 18*time.Second {
		t.Fatalf("openAICompatRetryAfter(fallback) = %v, want 18s", gotFallback)
	}
}
