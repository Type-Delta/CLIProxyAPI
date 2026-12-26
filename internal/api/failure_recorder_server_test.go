package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	proxyconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
)

// The handlers rebuild their execution context, so this runs the real server
// rather than a stub route.
func TestFailedRequestRecorderThroughServerHandlers(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"message":"bad field","type":"invalid_request_error"}}`))
	}))
	defer upstream.Close()

	cfg := &proxyconfig.Config{SDKConfig: sdkconfig.SDKConfig{APIKeys: []proxyconfig.APIKeyEntry{{Key: "test-key"}}}}
	server := newTestServerWithConfig(t, cfg)
	if !server.applyAccessConfig(nil, cfg) {
		t.Fatal("access configuration")
	}
	manager := server.handlers.AuthManager
	manager.RegisterExecutor(executor.NewOpenAICompatExecutor("recorder-provider", cfg))
	cred := &auth.Auth{ID: "failure-recorder-auth", Provider: "recorder-provider", Status: auth.StatusActive, Attributes: map[string]string{"base_url": upstream.URL + "/v1", "api_key": "mock-upstream"}}
	if _, err := manager.Register(context.Background(), cred); err != nil {
		t.Fatal(err)
	}
	registry.GetGlobalRegistry().RegisterClient(cred.ID, cred.Provider, []*registry.ModelInfo{{ID: "recorder-model"}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(cred.ID) })

	var mu sync.Mutex
	var records []coreusage.Record
	unregister, err := coreusage.RegisterSanitizerTapNamedPlugin("cpauk-analytics", usagePluginFunc(func(_ context.Context, record coreusage.Record) {
		mu.Lock()
		defer mu.Unlock()
		records = append(records, record)
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unregister(context.Background()) })

	for _, test := range []struct {
		name, path, key, body string
		provider, alias       string
	}{
		{"executor failure", "/v1/chat/completions", "test-key", `{"model":"recorder-model","messages":[{"role":"user","content":"hi"}]}`, "recorder-provider", "recorder-model"},
		{"executor streaming failure", "/v1/chat/completions", "test-key", `{"model":"recorder-model","stream":true,"messages":[{"role":"user","content":"hi"}]}`, "recorder-provider", "recorder-model"},
		{"executor failure through messages", "/v1/messages", "test-key", `{"model":"recorder-model","max_tokens":8,"messages":[{"role":"user","content":"hi"}]}`, "recorder-provider", "recorder-model"},
		{"unknown model", "/v1/chat/completions", "test-key", `{"model":"no-such-model","messages":[]}`, "cpa", "no-such-model"},
		{"unknown gemini model", "/v1beta/models/no-such-model:generateContent", "test-key", `{"contents":[]}`, "cpa", "no-such-model"},
		{"bad key", "/v1/responses", "wrong-key", `{"model":"recorder-model"}`, "cpa", ""},
		{"bad key on speech", "/v1/tts", "wrong-key", `{}`, "cpa", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			mu.Lock()
			records = nil
			mu.Unlock()
			request := httptest.NewRequest(http.MethodPost, test.path, strings.NewReader(test.body))
			request.Header.Set("Authorization", "Bearer "+test.key)
			request.Header.Set("Content-Type", "application/json")
			response := httptest.NewRecorder()
			server.engine.ServeHTTP(response, request)
			if response.Code < 400 {
				t.Fatalf("status = %d", response.Code)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(records) != 1 {
				t.Fatalf("records = %d, want 1: %+v", len(records), records)
			}
			if got := records[0]; got.Provider != test.provider || got.Alias != test.alias || strings.Contains(got.APIKey, "wrong-key") {
				t.Fatalf("provider = %q alias = %q", got.Provider, got.Alias)
			}
		})
	}
}
