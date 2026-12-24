package executor

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
	claudeauth "github.com/router-for-me/CLIProxyAPI/v8/internal/auth/claude"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

type fallbackEntrypointTransport func(*http.Request) (*http.Response, error)

func (f fallbackEntrypointTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// A client older than the default baseline does not replace a stored fallback
// profile. Its entrypoint must still reach the User-Agent and billing header alike.
func TestClaudeFallbackProfileUsesCallerEntrypointConsistently(t *testing.T) {
	stabilize := true
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%t", stream), func(t *testing.T) {
			helps.ResetClaudeDeviceProfileCache()
			t.Cleanup(helps.ResetClaudeDeviceProfileCache)
			executor := NewClaudeExecutor(&config.Config{ClaudeHeaderDefaults: config.ClaudeHeaderDefaults{StabilizeDeviceProfile: &stabilize}})
			auth := &cliproxyauth.Auth{
				ID:         fmt.Sprintf("fallback-entrypoint-%t", stream),
				Metadata:   map[string]any{"account_uuid": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", claudeauth.ClaudeDeviceIDsMetadataKey: []string{strings.Repeat("0", 64)}},
				Attributes: map[string]string{"api_key": "sk-ant-oat-test"},
			}
			var userAgent, billing string
			ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", http.RoundTripper(fallbackEntrypointTransport(func(r *http.Request) (*http.Response, error) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					return nil, err
				}
				userAgent, billing = r.Header.Get("User-Agent"), ojson.GetBytes(body, "system.0.text").String()
				header, response := http.Header{"Content-Type": {"application/json"}}, `{"id":"m","type":"message","model":"x","role":"assistant","content":[{"type":"text","text":"OK"}],"usage":{"input_tokens":1,"output_tokens":1}}`
				if ojson.GetBytes(body, "stream").Bool() {
					header.Set("Content-Type", "text/event-stream")
					response = "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
				}
				return &http.Response{StatusCode: http.StatusOK, Header: header, Body: io.NopCloser(strings.NewReader(response)), Request: r}, nil
			})))
			send := func(payload string, headers http.Header) {
				t.Helper()
				req := cliproxyexecutor.Request{Model: "claude-opus-4-6", Payload: []byte(payload)}
				opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatClaude, OriginalRequest: []byte(payload), Headers: headers, Stream: stream}
				if !stream {
					if _, err := executor.Execute(ctx, auth, req, opts); err != nil {
						t.Fatal(err)
					}
					return
				}
				result, err := executor.ExecuteStream(ctx, auth, req, opts)
				if err != nil {
					t.Fatal(err)
				}
				for range result.Chunks {
				}
			}

			send(`{"model":"claude-opus-4-6","max_tokens":16,"messages":[{"role":"user","content":"hello"}]}`, http.Header{"User-Agent": {"curl/8"}})
			for _, entrypoint := range []string{"sdk-ts", "claude-vscode", "cli"} {
				userID := `{"device_id":"` + strings.Repeat("a", 64) + `","account_uuid":"","session_id":"11111111-2222-4333-8444-555555555555"}`
				attribution := "x-anthropic-billing-header: cc_version=2.1.345.245; cc_entrypoint=" + entrypoint + "; cch=00000;"
				send(fmt.Sprintf(`{"model":"claude-opus-4-6","max_tokens":16,"system":[{"type":"text","text":%q}],"messages":[{"role":"user","content":"hello"}],"metadata":{"user_id":%q}}`, attribution, userID), http.Header{
					"User-Agent": {"claude-cli/2.1.345 (external, " + entrypoint + ")"}, "X-App": {"cli"},
					"Anthropic-Beta":              {"claude-code-20250219,oauth-2025-04-20"},
					"X-Stainless-Package-Version": {"0.128.0"}, "X-Stainless-Runtime-Version": {"v26.12.1"}, "X-Stainless-Os": {"Linux"}, "X-Stainless-Arch": {"x64"},
				})
				if !strings.Contains(userAgent, "(external, "+entrypoint+")") || !strings.Contains(billing, "cc_entrypoint="+entrypoint+";") {
					t.Errorf("%s: User-Agent = %q, billing = %q", entrypoint, userAgent, billing)
				}
			}
		})
	}
}
