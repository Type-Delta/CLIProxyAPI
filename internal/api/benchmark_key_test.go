package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v8/sdk/access"
)

type bearerPrincipal struct{}

func (bearerPrincipal) Identifier() string { return "test" }

func (bearerPrincipal) Authenticate(_ context.Context, r *http.Request) (*sdkaccess.Result, *sdkaccess.AuthError) {
	return &sdkaccess.Result{Provider: "test", Principal: strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")}, nil
}

// Every request goes through the real routes, so a route that skips the check fails here.
func TestBenchmarkKeyCannotSearchTheWeb(t *testing.T) {
	server := newTestServer(t)
	server.accessManager.SetProviders([]sdkaccess.Provider{bearerPrincipal{}})
	send := func(key, method, path, body string) (bool, string) {
		request := httptest.NewRequest(method, path, strings.NewReader(body))
		request.Header.Set("Authorization", "Bearer "+key)
		recorder := httptest.NewRecorder()
		server.engine.ServeHTTP(recorder, request)
		text := recorder.Body.String()
		return recorder.Code == http.StatusForbidden && strings.Contains(text, "benchmark tasks"), text
	}
	const gemini, neon = "/v1beta/models/gemini-4-neon:streamGenerateContent", `{"contents":[{"parts":[{"text":"what does googleSearch do"}],"role":"user"}],"tools":`
	for _, test := range []struct {
		name, method, path, body string
		refused                  bool
	}{
		// The first body is what Antigravity CLI 1.6.4 sends for a search.
		{"antigravity search", "POST", "/v1beta/models/gemini-3.1-flash-lite:generateContent", `{"contents":[{"parts":[{"text":"amazon linux 2023 eol"}],"role":"user"}],"tools":[{"googleSearch":{}}]}`, true},
		{"antigravity page", "POST", gemini, neon + `[{"url_context":{}}]}`, true},
		{"antigravity conversation", "POST", gemini, neon + `[{"functionDeclarations":[{"name":"search_web"}]}]}`, false},
		{"codex search", "POST", "/v1/responses", `{"model":"m","input":[],"tools":[{"type":"web_search"}]}`, true},
		{"codex search added later", "POST", "/v1/responses", `{"model":"m","input":[{"type":"additional_tools","tools":[{"type":"web_search_preview"}]}]}`, true},
		{"codex conversation", "POST", "/v1/responses", `{"model":"m","input":[{"role":"user","content":"web_search"}],"tools":[{"type":"function","name":"web_search"}]}`, false},
		{"codex summary", "POST", "/v1/responses/compact", `{"model":"m","input":[]}`, false},
		{"claude search", "POST", "/v1/messages", `{"model":"m","tools":[{"type":"web_search_20250305","name":"web_search"}]}`, true},
		{"claude page", "POST", "/v1/messages", `{"model":"m","tools":[{"type":"web_fetch_20250910","name":"web_fetch"}]}`, true},
		{"claude conversation", "POST", "/v1/messages", `{"model":"m","tools":[{"name":"Bash","input_schema":{}}]}`, false},
		{"claude token count", "POST", "/v1/messages/count_tokens", `{"model":"m"}`, false},
		{"codex models", "GET", "/v1/models?client_version=0.180.0", "", false},
		{"gemini models", "GET", "/v1beta/models", "", false},
		{"interactions", "POST", "/v1beta/interactions", `{}`, true},
		{"native antigravity", "POST", "/v1internal:generateContent", `{}`, true},
		{"chat completions", "POST", "/v1/chat/completions", `{}`, true},
		{"responses websocket", "GET", "/v1/responses", "", true},
		{"codex search endpoint", "POST", "/v1/alpha/search", `{}`, true},
		{"codex direct route", "POST", "/backend-api/codex/responses", `{}`, true},
		{"muse search", "POST", "/muse-code/search", `{}`, true},
		{"realtime", "POST", "/v1/realtime/client_secrets", `{}`, true},
	} {
		if refused, body := send(config.BenchmarkAPIKey, test.method, test.path, test.body); refused != test.refused {
			t.Errorf("%s: refused %v: %s", test.name, refused, body)
		}
		if refused, _ := send("test-key", test.method, test.path, test.body); refused {
			t.Errorf("%s: refused for an ordinary key", test.name)
		}
	}
}
