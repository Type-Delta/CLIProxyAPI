package auth

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executionregistry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

type policyGuardTestExecutor struct {
	claudeSafeguardRoutingExecutor
	calls   []string
	refusal error
	frames  []string
}

func (e *policyGuardTestExecutor) Execute(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	e.calls = append(e.calls, auth.ID)
	return cliproxyexecutor.Response{}, e.refusal
}

func (e *policyGuardTestExecutor) ExecuteStream(ctx context.Context, auth *Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	_, refusal := e.Execute(ctx, auth, req, opts)
	frames := e.frames
	if len(frames) == 0 {
		frames = []string{"data: {}\n\n"}
	}
	chunks := make(chan cliproxyexecutor.StreamChunk, len(frames)+1)
	for _, frame := range frames {
		chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(frame)}
	}
	if refusal != nil {
		chunks <- cliproxyexecutor.StreamChunk{Err: refusal}
	}
	close(chunks)
	return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
}

func TestOAuthPolicyGuardExecution(t *testing.T) {
	for _, test := range []struct {
		provider string
		model    string
		refusal  *Error
		stream   bool
		hard     bool
	}{
		{"claude", "claude-sonnet-4-6", &Error{HTTPStatus: 400, Message: "claude refusal (cyber)"}, false, false},
		{"codex", "gpt-5.4", &Error{HTTPStatus: 403, Code: "bio_policy"}, true, false},
		{"gemini", "gemini-2.5-pro", &Error{HTTPStatus: 403, Message: clienterror.GeminiFilterBlockMessagePrefix + " " + clienterror.GeminiFilterBlockPolicyURL}, true, false},
		{"antigravity", "gemini-3-pro", &Error{HTTPStatus: 400, Message: clienterror.GeminiFilterBlockMessagePrefix + " " + clienterror.GeminiFilterBlockPolicyURL}, true, true},
		{"codex", "gpt-5.4", &Error{HTTPStatus: 403, Code: "misalignment_policy_violation"}, false, true},
	} {
		t.Run(test.provider+"/"+test.refusal.Error(), func(t *testing.T) {
			manager := NewManager(nil, &FillFirstSelector{}, nil)
			now := time.Unix(1000, 0)
			manager.policyGuard.now = func() time.Time { return now }
			cfg := &config.Config{}
			cfg.Routing.OAuthSafeguard.PolicyGuard = config.OAuthPolicyGuardConfig{Enabled: true, SessionTTL: "10m"}
			manager.SetConfig(cfg)
			executor := &policyGuardTestExecutor{
				claudeSafeguardRoutingExecutor: claudeSafeguardRoutingExecutor{provider: test.provider},
				refusal:                        test.refusal,
			}
			manager.RegisterExecutor(executor)
			ids := []string{"guard-" + test.provider + "-a", "guard-" + test.provider + "-b"}
			for _, id := range ids {
				if _, err := manager.Register(t.Context(), &Auth{ID: id, Provider: test.provider, Status: StatusActive, Metadata: map[string]any{"access_token": "token"}}); err != nil {
					t.Fatal(err)
				}
				registry.GetGlobalRegistry().RegisterClient(id, test.provider, []*registry.ModelInfo{{ID: test.model}, {ID: test.model + "-other"}})
				t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
			}
			execute := func(model, payload, caller string) error {
				t.Helper()
				req := cliproxyexecutor.Request{Model: model, Payload: []byte(payload)}
				opts := cliproxyexecutor.Options{
					Headers:  http.Header{"X-Session-Id": {"policy-guard-test-session"}},
					Metadata: map[string]any{cliproxyexecutor.CallerScopeMetadataKey: caller},
				}
				if !test.stream {
					_, err := manager.Execute(t.Context(), []string{test.provider}, req, opts)
					return err
				}
				result, err := manager.ExecuteStream(t.Context(), []string{test.provider}, req, opts)
				if err != nil {
					return err
				}
				for chunk := range result.Chunks {
					if chunk.Err != nil {
						err = chunk.Err
					}
				}
				return err
			}
			requireCalls := func(want int) {
				t.Helper()
				if len(executor.calls) != want {
					t.Fatalf("upstream calls = %v, want %d calls", executor.calls, want)
				}
				for _, id := range executor.calls {
					if id != ids[0] {
						t.Fatalf("upstream calls spilled over: %v", executor.calls)
					}
				}
			}
			requireQuarantine := func(err error) {
				t.Helper()
				if err == nil || clienterror.HTTPStatusFromError(err) != 400 || !strings.Contains(err.Error(), "OAuth safeguard blocked this session") {
					t.Fatalf("expected quarantine, got %v", err)
				}
			}
			const first = `{"messages":[{"role":"user","content":"one"}]}`
			const second = `{"messages":[{"role":"user","content":"two"}]}`
			const third = `{"messages":[{"role":"user","content":"three"}]}`
			if err := execute(test.model, first, "caller"); err == nil || strings.Contains(err.Error(), "OAuth safeguard") {
				t.Fatalf("first request lost original refusal: %v", err)
			}
			requireCalls(1)
			now = now.Add(5 * time.Second)
			if test.hard {
				requireQuarantine(execute(test.model+"-other", second, "caller"))
				requireCalls(1)
			} else {
				if err := execute(test.model, first, "caller"); err == nil || strings.Contains(err.Error(), "OAuth safeguard") {
					t.Fatalf("retry lost original refusal: %v", err)
				}
				requireCalls(1)
				now = now.Add(55 * time.Second)
				if err := execute(test.model, first, "caller"); err == nil {
					t.Fatal("upstream refusal after replay expiry missing")
				}
				requireCalls(2)
				if test.provider == "claude" {
					held, _ := manager.GetByID(ids[0])
					held.Disabled = true
					held.Status = StatusDisabled
					if _, err := manager.Update(t.Context(), held); err != nil {
						t.Fatal(err)
					}
					if err := execute(test.model+"-other", second, "caller"); err == nil {
						t.Fatal("request with unavailable pinned credential succeeded")
					}
					requireCalls(2)
					held.Disabled = false
					held.Status = StatusActive
					if _, err := manager.Update(t.Context(), held); err != nil {
						t.Fatal(err)
					}
				}
				if err := execute(test.model+"-other", first, "caller"); err == nil || strings.Contains(err.Error(), "OAuth safeguard") {
					t.Fatalf("different model lost original refusal: %v", err)
				}
				if err := execute(test.model, third, "caller"); err == nil || strings.Contains(err.Error(), "OAuth safeguard") {
					t.Fatalf("third distinct request lost original refusal: %v", err)
				}
				requireQuarantine(execute(test.model, second, "caller"))
				requireCalls(4)
			}
			before := len(executor.calls)
			_ = execute(test.model, first, "different-caller")
			requireCalls(before + 1)
			now = now.Add(9 * time.Minute)
			requireQuarantine(execute(test.model, first, "caller"))
			now = now.Add(9 * time.Minute)
			requireQuarantine(execute(test.model, first, "caller"))
			requireCalls(before + 1)
			now = now.Add(10 * time.Minute)
			_ = execute(test.model, first, "caller")
			requireCalls(before + 2)
		})
	}
}

func TestOAuthPolicyGuardSeparatesProvidersAndCredentialKinds(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	cfg := &config.Config{}
	cfg.Routing.OAuthSafeguard.PolicyGuard.Enabled = true
	manager.SetConfig(cfg)
	providers := []string{"claude", "codex"}
	opts := cliproxyexecutor.Options{Headers: http.Header{"X-Session-Id": {"shared"}}}
	req := cliproxyexecutor.Request{Model: "model", Payload: []byte(`{}`)}
	ctx := manager.withPolicyGuard(t.Context(), providers, req, opts, false)
	block := &Error{HTTPStatus: 400, Message: "claude refusal (general_harms)"}
	apiKey := &Auth{ID: "key", Attributes: map[string]string{AttributeAPIKey: "test-key"}}
	if manager.observePolicyGuard(ctx, apiKey, "claude", block) {
		t.Fatal("API key refusal entered OAuth policy state")
	}
	oauth := &Auth{ID: "oauth", Metadata: map[string]any{"access_token": "token"}}
	if !manager.observePolicyGuard(ctx, oauth, "claude", block) {
		t.Fatal("OAuth refusal was not recorded")
	}
	if err := manager.checkPolicyGuardDispatch(ctx, "claude", oauth); err == nil {
		t.Fatal("Claude OAuth should be quarantined")
	}
	if err := manager.checkPolicyGuardDispatch(ctx, "codex", oauth); err != nil {
		t.Fatalf("Claude block affected Codex: %v", err)
	}
	apiKeyContext := manager.withPolicyGuard(withRequiredAuthKind(t.Context(), AuthKindAPIKey), providers, req, opts, false)
	if _, _, _, err := manager.applyPolicyGuardPin(apiKeyContext, providers, opts); err != nil {
		t.Fatalf("OAuth quarantine affected an API-key-only route: %v", err)
	}
}

func TestOAuthPolicyGuardReplaysNativeClaudeStream(t *testing.T) {
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	cfg := &config.Config{}
	cfg.Routing.OAuthSafeguard.PolicyGuard.FallbackThreshold = 2
	cfg.ClaudeHeaderDefaults.OAuthSafeguard = true
	manager.SetConfig(cfg)
	exec := &policyGuardTestExecutor{
		claudeSafeguardRoutingExecutor: claudeSafeguardRoutingExecutor{provider: "claude"},
		refusal:                        &Error{HTTPStatus: 400, Message: "claude refusal (cyber)"},
		frames: []string{
			"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_refusal\",\"content\":[]}}\n\n",
			"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"refusal\",\"stop_details\":{\"category\":\"cyber\"}}}\n\n",
			"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
		},
	}
	manager.RegisterExecutor(exec)
	const model = "claude-opus-5-5"
	credential := &Auth{ID: "native-guard", Provider: "claude", Metadata: map[string]any{"access_token": "token"}}
	if _, err := manager.Register(t.Context(), credential); err != nil {
		t.Fatal(err)
	}
	registry.GetGlobalRegistry().RegisterClient(credential.ID, "claude", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(credential.ID) })
	call := func(payload string) (*cliproxyexecutor.StreamResult, error) {
		return manager.ExecuteStream(t.Context(), []string{"claude"}, cliproxyexecutor.Request{Model: model, Payload: []byte(payload)},
			cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatClaude, Stream: true,
				Headers: http.Header{"X-Session-Id": {"native-refusal-session"}}})
	}
	for i, payload := range []string{`{"n":1}`, `{"n":1}`, `{"n":2}`} {
		result, err := call(payload)
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		var frames strings.Builder
		for chunk := range result.Chunks {
			if i == 1 && chunk.Err != nil {
				t.Fatalf("replay sent terminal error: %v", chunk.Err)
			}
			frames.Write(chunk.Payload)
		}
		if frames.String() != strings.Join(exec.frames, "") {
			t.Fatalf("request %d frames = %q", i, frames.String())
		}
		if i == 1 && len(exec.calls) != 1 {
			t.Fatalf("replay dispatched upstream: %v", exec.calls)
		}
	}
	result, err := call(`{"n":1}`)
	if result != nil || clienterror.HTTPStatusFromError(err) != 400 || !strings.Contains(err.Error(), "OAuth safeguard") || len(exec.calls) != 2 {
		t.Fatalf("quarantine = %v, %v, calls %v", result, err, exec.calls)
	}
}

func TestOAuthPolicyGuardQuarantineAllowsAPIKeys(t *testing.T) {
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	cfg := &config.Config{}
	cfg.Routing.OAuthSafeguard.PolicyGuard.Enabled = true
	manager.SetConfig(cfg)
	exec := &policyGuardTestExecutor{claudeSafeguardRoutingExecutor: claudeSafeguardRoutingExecutor{provider: "claude"}}
	manager.RegisterExecutor(exec)
	const model = "claude-opus-5-5"
	oauth := &Auth{ID: "guard-mixed-a-oauth", Provider: "claude", Metadata: map[string]any{"access_token": "token"}}
	apiKey := &Auth{ID: "guard-mixed-b-key", Provider: "claude", Attributes: map[string]string{AttributeAPIKey: "key"}}
	for _, auth := range []*Auth{oauth, apiKey} {
		if _, err := manager.Register(t.Context(), auth); err != nil {
			t.Fatal(err)
		}
		registry.GetGlobalRegistry().RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })
	}
	req := cliproxyexecutor.Request{Model: model, Payload: []byte(`{}`)}
	opts := cliproxyexecutor.Options{Headers: http.Header{"X-Session-Id": {"guard-mixed"}}}
	providers := []string{"claude"}
	ctx := manager.withPolicyGuard(t.Context(), providers, req, opts, false)
	manager.observePolicyGuard(ctx, oauth, "claude", &Error{HTTPStatus: 400, Message: "claude refusal (general_harms)"})
	for _, pin := range []string{apiKey.ID, "", oauth.ID} {
		opts.Metadata = map[string]any{cliproxyexecutor.PinnedAuthMetadataKey: pin}
		_, err := manager.Execute(t.Context(), providers, req, opts)
		if pin == oauth.ID {
			if clienterror.HTTPStatusFromError(err) != 400 || !strings.Contains(err.Error(), "OAuth safeguard") {
				t.Fatalf("OAuth pin returned %v", err)
			}
		} else if err != nil || exec.calls[len(exec.calls)-1] != apiKey.ID {
			t.Fatalf("pin %q selected %v, error %v", pin, exec.calls, err)
		}
	}
}

func TestOAuthPolicyGuardProviderSettings(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	cfg := &config.Config{}
	cfg.Antigravity.OAuthSafeguard = true
	manager.SetConfig(cfg)
	providers := []string{"claude", "antigravity"}
	req := cliproxyexecutor.Request{Model: "test", Payload: []byte(`{}`)}
	opts := cliproxyexecutor.Options{Headers: http.Header{"X-Session-Id": {"provider-settings"}}}
	ctx := manager.withPolicyGuard(t.Context(), providers, req, opts, false)
	auth := &Auth{ID: "oauth", Metadata: map[string]any{"access_token": "token"}}
	refusal := &Error{HTTPStatus: 400, Message: "claude refusal (general_harms)"}
	if manager.observePolicyGuard(ctx, auth, "claude", refusal) || !manager.observePolicyGuard(ctx, auth, "antigravity", refusal) {
		t.Fatal("guard did not honor individual provider settings")
	}
}

func TestOAuthPolicyGuardReplayNormalizesCodexBadGateway(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	cfg := &config.Config{}
	cfg.Routing.OAuthSafeguard.PolicyGuard.Enabled = true
	manager.SetConfig(cfg)
	providers := []string{"codex"}
	opts := cliproxyexecutor.Options{Headers: http.Header{"X-Session-Id": {"codex-refusal"}}}
	ctx := manager.withPolicyGuard(t.Context(), providers, cliproxyexecutor.Request{Model: "gpt"}, opts, false)
	auth := &Auth{ID: "codex-oauth", Metadata: map[string]any{"access_token": "token"}}
	if !manager.observePolicyGuard(ctx, auth, "codex", &Error{HTTPStatus: http.StatusBadGateway, Code: "content_filter", Message: "filtered"}) {
		t.Fatal("refusal not recorded")
	}
	if err := manager.checkPolicyGuardDispatch(ctx, "codex", auth); clienterror.HTTPStatusFromError(err) != http.StatusBadRequest {
		t.Fatalf("replayed status = %d, error = %v", clienterror.HTTPStatusFromError(err), err)
	}
}

func TestOAuthPolicyGuardPrunesReplayAndBoundsSessions(t *testing.T) {
	now := time.Unix(1000, 0)
	guard := &PolicyGuard{now: func() time.Time { return now }}
	req := policyGuardRequest{session: "expired-replay", ttl: time.Hour, threshold: 3, global: true}
	refusal := &Error{HTTPStatus: 400, Message: "refusal"}
	guard.observe(req, "claude", "a", clienterror.PolicyBlock{}, refusal)
	now = now.Add(policyReplayTTL)
	guard.check(req, []string{"claude"})
	session := guard.sessions[req.key("claude")]
	if session.refusals[req.request].err != nil {
		t.Fatal("expired refusal payload retained")
	}
	guard.observe(req, "claude", "a", clienterror.PolicyBlock{Severity: clienterror.Hard}, refusal)
	if !session.quarantine || len(session.refusals) != 0 {
		t.Fatal("quarantine retained refusal payloads")
	}
	for i := range 4096 {
		now = now.Add(time.Millisecond)
		req.session = strconv.Itoa(i)
		guard.observe(req, "claude", "a", clienterror.PolicyBlock{}, refusal)
	}
	if len(guard.sessions) > 4096 || guard.sessions[req.key("claude")] == nil || guard.sessions[policySessionKey{provider: "claude", session: "expired-replay"}] != nil {
		t.Fatalf("session limit or eviction violated, size = %d", len(guard.sessions))
	}
}

func TestOAuthPolicyGuardRechecksAfterConcurrentRefusal(t *testing.T) {
	for _, tc := range []struct {
		name, message, want string
		pinOther            bool
	}{
		{"quarantine", "claude refusal (general_harms)", "OAuth safeguard blocked this session", false},
		{"dedup", "claude refusal (cyber)", "claude refusal (cyber)", false},
		{"pin", "claude refusal (cyber)", "Continue using the original credential", true},
	} {
		for _, mode := range []string{"home", "stream"} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				manager := NewManager(nil, &FillFirstSelector{}, nil)
				cfg := &config.Config{}
				cfg.Routing.OAuthSafeguard.PolicyGuard.Enabled = true
				auth := &Auth{ID: "guard-concurrent-" + mode, Provider: "claude", Metadata: map[string]any{"access_token": "token"}}
				const model = "claude-opus-5-5"
				if mode == "home" {
					cfg.Home.Enabled = true
					dispatcher := &fixtureHomeDispatcher{payload: []byte(`{"auth":{"id":"guard-concurrent-home","provider":"claude","metadata":{"access_token":"token"}}}`)}
					manager.PublishHomeDispatch(dispatcher, executionregistry.New(), 1)
				} else {
					if _, err := manager.Register(t.Context(), auth); err != nil {
						t.Fatal(err)
					}
					registry.GetGlobalRegistry().RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: model}})
					t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })
				}
				manager.SetConfig(cfg)
				exec := &policyGuardTestExecutor{claudeSafeguardRoutingExecutor: claudeSafeguardRoutingExecutor{provider: "claude"}}
				manager.RegisterExecutor(exec)
				preparing := make(chan struct{})
				proceed := make(chan struct{})
				opts := cliproxyexecutor.Options{
					Headers: http.Header{"X-Session-Id": {"concurrent-refusal"}},
					RequestAfterAuthInterceptor: func(context.Context, cliproxyexecutor.RequestAfterAuthInterceptRequest) cliproxyexecutor.RequestAfterAuthInterceptResponse {
						close(preparing)
						<-proceed
						return cliproxyexecutor.RequestAfterAuthInterceptResponse{}
					},
				}
				providers := []string{"claude"}
				req := cliproxyexecutor.Request{Model: model, Payload: []byte(`{}`)}
				result := make(chan error, 1)
				go func() {
					if mode == "stream" {
						stream, err := manager.ExecuteStream(t.Context(), providers, req, opts)
						if stream != nil {
							for range stream.Chunks {
							}
						}
						result <- err
					} else {
						_, err := manager.Execute(t.Context(), providers, req, opts)
						result <- err
					}
				}()
				select {
				case <-preparing:
				case err := <-result:
					t.Fatalf("call ended before preparation: %v", err)
				}
				refusedReq, refusedAuth := req, auth
				if tc.pinOther {
					refusedReq.Payload = []byte(`{"other":true}`)
					refusedAuth = auth.Clone()
					refusedAuth.ID += "-other"
				}
				ctx := manager.withPolicyGuard(t.Context(), providers, refusedReq, opts, false)
				manager.observePolicyGuard(ctx, refusedAuth, "claude", &Error{HTTPStatus: 400, Message: tc.message})
				close(proceed)
				if err := <-result; clienterror.HTTPStatusFromError(err) != 400 || !strings.Contains(err.Error(), tc.want) || len(exec.calls) != 0 {
					t.Fatalf("dispatch after concurrent refusal: %v, calls %v", err, exec.calls)
				}
			})
		}
	}
}

func TestOAuthPolicyGuardHomeQuarantineAllowsAPIKeys(t *testing.T) {
	const oauth = `{"auth":{"id":"oauth","provider":"claude","metadata":{"access_token":"token"}}}`
	const apiKey = `{"auth":{"id":"api-key","provider":"claude","attributes":{"api_key":"test-key"}}}`
	dispatcher := &fixtureHomeDispatcher{payloads: [][]byte{[]byte(oauth), []byte(apiKey), []byte(apiKey)}}
	manager := newHomeSelectionTestManager(t, dispatcher)
	cfg := &config.Config{}
	cfg.Home.Enabled = true
	cfg.Routing.OAuthSafeguard.PolicyGuard.Enabled = true
	manager.SetConfig(cfg)
	exec := &policyGuardTestExecutor{claudeSafeguardRoutingExecutor: claudeSafeguardRoutingExecutor{provider: "claude"}}
	manager.RegisterExecutor(exec)
	providers := []string{"claude"}
	req := cliproxyexecutor.Request{Model: "claude-opus-5-5", Payload: []byte(`{}`)}
	opts := cliproxyexecutor.Options{Headers: http.Header{"X-Session-Id": {"home-api-key-guard"}}}
	ctx := manager.withPolicyGuard(t.Context(), providers, req, opts, false)
	auth := &Auth{ID: "oauth", Provider: "claude", Metadata: map[string]any{"access_token": "token"}}
	manager.observePolicyGuard(ctx, auth, "claude", &Error{HTTPStatus: 400, Message: "claude refusal (general_harms)"})
	for _, pin := range []string{"", "api-key"} {
		opts.Metadata = map[string]any{cliproxyexecutor.PinnedAuthMetadataKey: pin}
		if _, err := manager.Execute(t.Context(), providers, req, opts); err != nil {
			t.Fatalf("Home API key request with pin %q: %v", pin, err)
		}
	}
	if strings.Join(exec.calls, ",") != "api-key,api-key" || dispatcher.calls != 3 {
		t.Fatalf("Home dispatched %v after %d picks", exec.calls, dispatcher.calls)
	}
}

func TestOAuthPolicyGuardLateQuarantineFallsBackToAPIKey(t *testing.T) {
	const model = "claude-opus-5-5"
	const oauthPayload = `{"auth":{"id":"guard-late-oauth","provider":"claude","metadata":{"access_token":"token"}}}`
	const apiKeyPayload = `{"auth":{"id":"guard-late-api-key","provider":"claude","attributes":{"api_key":"test-key"}}}`

	for _, mode := range []string{"local", "stream", "home", "home-stream"} {
		t.Run(mode, func(t *testing.T) {
			homeMode := strings.HasPrefix(mode, "home")
			streamMode := strings.HasSuffix(mode, "stream")
			oauthAuth := &Auth{ID: "guard-late-oauth-" + mode, Provider: "claude", Metadata: map[string]any{"access_token": "token"}}
			apiKeyAuth := &Auth{ID: "guard-late-api-key-" + mode, Provider: "claude", Attributes: map[string]string{"api_key": "test-key"}}
			cfg := &config.Config{}
			cfg.Routing.OAuthSafeguard.PolicyGuard.Enabled = true

			var manager *Manager
			if homeMode {
				cfg.Home.Enabled = true
				dispatcher := &fixtureHomeDispatcher{payloads: [][]byte{[]byte(oauthPayload), []byte(apiKeyPayload)}}
				manager = newHomeSelectionTestManager(t, dispatcher)
			} else {
				manager = NewManager(nil, &RoundRobinSelector{}, nil)
				for _, candidate := range []*Auth{oauthAuth, apiKeyAuth} {
					if _, err := manager.Register(t.Context(), candidate); err != nil {
						t.Fatal(err)
					}
					registry.GetGlobalRegistry().RegisterClient(candidate.ID, "claude", []*registry.ModelInfo{{ID: model}})
					id := candidate.ID
					t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
				}
			}
			manager.SetConfig(cfg)
			exec := &policyGuardTestExecutor{claudeSafeguardRoutingExecutor: claudeSafeguardRoutingExecutor{provider: "claude"}}
			manager.RegisterExecutor(exec)

			preparing := make(chan struct{})
			proceed := make(chan struct{})
			var intercepted atomic.Bool
			opts := cliproxyexecutor.Options{
				Headers: http.Header{"X-Session-Id": {"late-quarantine-" + mode}},
				RequestAfterAuthInterceptor: func(context.Context, cliproxyexecutor.RequestAfterAuthInterceptRequest) cliproxyexecutor.RequestAfterAuthInterceptResponse {
					if intercepted.CompareAndSwap(false, true) {
						close(preparing)
						<-proceed
					}
					return cliproxyexecutor.RequestAfterAuthInterceptResponse{}
				},
			}
			providers := []string{"claude"}
			req := cliproxyexecutor.Request{Model: model, Payload: []byte(`{}`)}
			result := make(chan error, 1)
			go func() {
				if streamMode {
					stream, err := manager.ExecuteStream(t.Context(), providers, req, opts)
					if stream != nil {
						for range stream.Chunks {
						}
					}
					result <- err
					return
				}
				_, err := manager.Execute(t.Context(), providers, req, opts)
				result <- err
			}()

			select {
			case <-preparing:
			case err := <-result:
				t.Fatalf("call ended before preparation: %v", err)
			}
			ctx := manager.withPolicyGuard(t.Context(), providers, req, opts, streamMode)
			manager.observePolicyGuard(ctx, oauthAuth, "claude", &Error{HTTPStatus: 400, Message: "claude refusal (general_harms)"})
			close(proceed)

			if err := <-result; err != nil {
				t.Fatalf("late quarantine should fall back to API key, got error: %v", err)
			}
			wantAuthID := apiKeyAuth.ID
			if homeMode {
				wantAuthID = "guard-late-api-key"
			}
			if len(exec.calls) != 1 || exec.calls[0] != wantAuthID {
				t.Fatalf("dispatched auths = %v, want [%s]", exec.calls, wantAuthID)
			}
		})
	}
}
