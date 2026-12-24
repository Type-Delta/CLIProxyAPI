package auth

import (
	"context"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/kvstore"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	ex "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/routing"
	cliproxysession "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/session"
	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func registerModelAuths(t *testing.T, m *Manager, model string, auths ...*Auth) {
	t.Helper()
	for _, a := range auths {
		if _, err := m.Register(WithSkipPersist(context.Background()), a); err != nil {
			t.Fatal(err)
		}
		id := a.ID
		registry.GetGlobalRegistry().RegisterClient(id, a.Provider, []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}
}

// DL070: advisor-made bindings must carry the creating request ID.
func TestAdvisorBindingKeepsCreatingRequest(t *testing.T) {
	const model = "merge-prov"
	sel := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &FillFirstSelector{}, TTL: time.Hour})
	defer sel.Stop()
	m := NewManager(nil, sel, nil)
	m.RegisterExecutor(schedulerTestExecutor{provider: "claude"})
	registerModelAuths(t, m, model, &Auth{ID: "merge-a", Provider: "claude", Status: StatusActive}, &Auth{ID: "merge-b", Provider: "claude", Status: StatusActive})
	m.SetPluginScheduler(&testBindingAdvisorScheduler{advisorActive: true, advise: func(context.Context, pluginapi.SchedulerPickRequest) (pluginapi.SchedulerPickResponse, bool, error) {
		return pluginapi.SchedulerPickResponse{Handled: true, AuthID: "merge-b"}, true, nil
	}})
	first := coreusage.NewProxyRequestID()
	opts := func() ex.Options {
		return ex.Options{Headers: http.Header{"X-Session-Id": {"prov"}}, Metadata: map[string]any{}}
	}
	ctx := coreusage.WithProxyRequestID(context.Background(), first)
	p, _, err := m.pickNext(ctx, "claude", model, opts(), nil)
	if err != nil || p.ID != "merge-b" {
		t.Fatal(p, err)
	}
	ctx2, holder := routing.WithTraceHolder(coreusage.WithProxyRequestID(context.Background(), coreusage.NewProxyRequestID()))
	if p, _, err = m.pickNext(ctx2, "claude", model, opts(), nil); err != nil || p.ID != "merge-b" {
		t.Fatal(p, err)
	}
	if got := holder.Last().Affinity.BoundRequestID; got != first {
		t.Fatalf("bound request = %q, want %q (state %v)", got, first, holder.Last().Affinity.State)
	}
}

// DL075: an advisor-made binding must be durable when the pick returns.
func TestAdvisorBindingIsDurableAfterPick(t *testing.T) {
	if err := kvstore.ConfigureLocal(true, filepath.Join(t.TempDir(), "kv.db")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = kvstore.ShutdownLocal() })
	for _, advised := range []bool{false, true} {
		sel := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &FillFirstSelector{}, TTL: time.Hour, Persistent: true})
		auths := []*Auth{{ID: "p-a", Provider: "claude", Status: StatusActive}, {ID: "p-b", Provider: "claude", Status: StatusActive}}
		sid := "plain"
		ctx := context.Background()
		if advised {
			sid = "advised"
			ctx = withSessionBindingAdvisor(ctx, &testBindingAdvisorScheduler{advisorActive: true, advise: func(context.Context, pluginapi.SchedulerPickRequest) (pluginapi.SchedulerPickResponse, bool, error) {
				return pluginapi.SchedulerPickResponse{Handled: true, AuthID: "p-b"}, true, nil
			}})
		}
		if _, err := sel.Pick(ctx, "claude", "m", ex.Options{Headers: http.Header{"X-Session-Id": {sid}}, Metadata: map[string]any{}}, auths); err != nil {
			t.Fatal(err)
		}
		_, entries, err := kvstore.OpenPersistentMap("routing:session-affinity:v1:", 64, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		want := 1
		if advised {
			want = 2
		}
		if len(entries) != want {
			t.Errorf("advised=%v: %d durable bindings after Pick, want %d", advised, len(entries), want)
		}
	}
}

// DL061: transient failover of a binding found through the fallback key must obey rules.
func TestFallbackKeyFailoverObeysRoutingRules(t *testing.T) {
	const model = "merge-fb"
	sel := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &FillFirstSelector{}, TTL: time.Hour, RebindOn: SessionAffinityRebindOnQuota})
	defer sel.Stop()
	m := NewManager(nil, sel, nil)
	m.RegisterExecutor(schedulerTestExecutor{provider: "claude"})
	mk := func(id, prio string) *Auth {
		return &Auth{ID: id, Provider: "claude", Status: StatusActive, Attributes: map[string]string{"priority": prio}}
	}
	registerModelAuths(t, m, model, mk("fb-bound", "20"), mk("fb-high", "10"), mk("fb-rule", "0"))
	cfg, err := internalconfig.ParseConfigBytes([]byte("routing:\n  rules:\n    - route-to: [fb-rule]\n"))
	if err != nil {
		t.Fatal(err)
	}
	m.SetConfig(cfg)
	for _, viaFallback := range []bool{false, true} {
		sel.cache.Set("claude::parent::"+model, "fb-bound")
		opts := ex.Options{Metadata: map[string]any{}}
		opts.OriginalRequest = []byte(`{"messages":[{"role":"user","content":"hello"}]}`)
		// Derive the real IDs so the cache key matches the selector's lookup.
		full := ex.Options{Metadata: map[string]any{}, OriginalRequest: []byte(`{"messages":[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"more"}]}`)}
		prim, fb := extractSessionIDs(full.Headers, full.OriginalRequest, full.Metadata)
		t.Logf("primary=%q fallback=%q", prim, fb)
		if fb == "" || prim == "" {
			t.Skip("no fallback identity")
		}
		sel.matcher.Clear()
		sel.cache.Invalidate("claude::" + prim + "::" + model)
		sel.cache.Invalidate("claude::" + fb + "::" + model)
		key := prim
		if viaFallback {
			key = fb
		}
		sel.cache.Set("claude::"+key+"::"+model, "fb-bound")
		m.MarkResult(context.Background(), Result{AuthID: "fb-bound", Provider: "claude", Model: model, Error: &Error{HTTPStatus: 503, Message: "temporary"}})
		p, _, errPick := m.pickNext(context.Background(), "claude", model, full, nil)
		if errPick != nil {
			t.Fatal(errPick)
		}
		if p.ID != "fb-rule" {
			t.Errorf("viaFallback=%v picked %s, want fb-rule", viaFallback, p.ID)
		}
	}
}

// Real order: Enrich, store stream context, pick with the same metadata map.
func TestContinuityStreamContextKeepsSessionBinding(t *testing.T) {
	for name, body := range map[string]string{
		"prompt_cache_key": `{"model":"merge-cont","prompt_cache_key":"sess-body","input":[{"type":"message","role":"user","content":"hi"}]}`,
		"lcp":              `{"model":"merge-cont","input":[{"type":"message","role":"user","content":"a fairly long first message for the prefix matcher"},{"type":"message","role":"assistant","content":"reply"},{"type":"message","role":"user","content":"next"}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			const model = "merge-cont"
			sel := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &FillFirstSelector{}, TTL: time.Hour})
			defer sel.Stop()
			m := NewManager(nil, sel, nil)
			m.RegisterExecutor(&continuityTestExecutor{provider: "codex"})
			registerContinuityAuths(t, m, model, "e-a", "e-b")
			opts := ex.Options{Metadata: map[string]any{}, OriginalRequest: []byte(body), SourceFormat: translator.FormatOpenAIResponse}
			_, opts = cliproxysession.Enrich(ex.Request{Model: model, Payload: []byte(body)}, opts)
			s := &continuitySession{}
			s.setLastStreamContext([]string{"codex"}, model, opts)
			p, _, err := m.pickNext(context.Background(), "codex", model, opts, nil)
			if err != nil {
				t.Fatal(err)
			}
			_, _, saved := s.getLastStreamContext()
			ids := func(o ex.Options) (out []string) {
				for _, c := range m.buildCodexContinuityCandidates(context.Background(), []string{"codex"}, model, o, 0, false, 0, time.Now()) {
					out = append(out, c.ID)
				}
				return
			}
			a, b := ids(opts), ids(saved)
			t.Logf("bound=%s full=%v saved=%v", p.ID, a, b)
			if len(a) != len(b) {
				t.Errorf("continuity candidates widened from %v to %v", a, b)
			}
		})
	}
}

func registerContinuityAuths(t *testing.T, m *Manager, model string, ids ...string) {
	for _, id := range ids {
		if _, err := m.Register(WithSkipPersist(context.Background()), &Auth{ID: id, Provider: "codex", Status: StatusActive}); err != nil {
			t.Fatal(err)
		}
		registerTestAdvisorModel(t, id, "codex", model)
	}
}

// Fork keeps a "mixed" alias for antigravity bindings; advisor bindings must too.
func TestAdvisorBindingKeepsAntigravityMixedAlias(t *testing.T) {
	for _, advised := range []bool{false, true} {
		sel := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &FillFirstSelector{}, TTL: time.Hour})
		ctx := context.Background()
		if advised {
			ctx = withSessionBindingAdvisor(ctx, &testBindingAdvisorScheduler{advisorActive: true, advise: func(context.Context, pluginapi.SchedulerPickRequest) (pluginapi.SchedulerPickResponse, bool, error) {
				return pluginapi.SchedulerPickResponse{Handled: true, AuthID: "b"}, true, nil
			}})
		}
		mk := func(id string) *Auth {
			return &Auth{ID: id, Provider: "antigravity", Status: StatusActive, Metadata: map[string]any{"access_token": id}}
		}
		if _, err := sel.Pick(ctx, "antigravity", "m", ex.Options{Headers: http.Header{"X-Session-Id": {"s"}}, Metadata: map[string]any{}}, []*Auth{mk("a"), mk("b")}); err != nil {
			t.Fatal(err)
		}
		_, ok := sel.cache.Get("mixed::header:s::m")
		if !ok {
			t.Errorf("advised=%v: mixed alias missing", advised)
		}
		sel.Stop()
	}
}

func durationPtrForMerge(d time.Duration) *time.Duration { return &d }

// 429 with a long window, then an independent 503, then an explicit reset.
func TestResetCredentialQuotaKeepsIndependentCooldown(t *testing.T) {
	now := time.Now()
	a := &Auth{ID: "a", Provider: "claude", Status: StatusActive}
	ApplyCredentialFeedback(a, Result{AuthID: "a", Provider: "claude", Model: "m", RetryAfter: durationPtrForMerge(time.Hour), Error: &Error{HTTPStatus: 429, Message: "quota"}}, now, CredentialResultPolicy{})
	ApplyCredentialFeedback(a, Result{AuthID: "a", Provider: "claude", Model: "m", RetryAfter: durationPtrForMerge(10 * time.Minute), Error: &Error{HTTPStatus: http.StatusServiceUnavailable, Message: "busy"}}, now.Add(time.Second), CredentialResultPolicy{})
	r := ResetCredentialQuota(a, nil, now.Add(2*time.Second))
	s := a.ModelStates["m"]
	t.Logf("reset=%+v unavailable=%v retry=%v err=%v", r, s.Unavailable, s.NextRetryAfter.Sub(now), s.LastError)
	if !s.Unavailable {
		t.Fatal("independent 503 cooldown lost by quota reset")
	}
}

func TestScopedQuotaShadowSurvivesCooldownRestore(t *testing.T) {
	now := time.Now()
	a := &Auth{ID: "a", Provider: "claude", Status: StatusActive}
	p := CredentialResultPolicy{}
	ApplyCredentialFeedback(a, Result{AuthID: "a", Provider: "claude", Model: "m", RetryAfter: durationPtrForMerge(time.Hour), Error: &Error{HTTPStatus: 429, Message: "quota"}}, now, p)
	ApplyCredentialFeedback(a, Result{AuthID: "a", Provider: "claude", Model: "m", RetryAfter: durationPtrForMerge(10 * time.Minute), Error: &Error{HTTPStatus: 503, Message: "busy"}}, now.Add(time.Second), p)
	recs := CloneCredentialCooldowns(CredentialCooldowns(a, now, false))
	b := &Auth{ID: "a", Provider: "claude", Status: StatusActive}
	RestoreCredentialCooldowns(b, recs, now, false)
	s := b.ModelStates["m"]
	if s == nil || s.scopedQuotaShadow == nil || !s.scopedQuotaShadow.Unavailable {
		t.Fatalf("scoped shadow lost: %+v", s)
	}
}

// A successful request must not erase the cross-account mark of a binding.
func TestTouchKeepsCrossAccountMark(t *testing.T) {
	c := NewSessionCache(time.Hour)
	t.Cleanup(c.Stop)
	c.setAliasesWithCrossAccount("auth-b", true, "k")
	if _, xa, _ := c.GetWithState("k"); !xa {
		t.Fatal("setup")
	}
	if !c.Touch("k", "auth-b") {
		t.Fatal("touch")
	}
	if _, xa, _ := c.GetWithState("k"); !xa {
		t.Fatal("Touch cleared crossAccount")
	}
}

// Common to all three trees: continue rule on a mid-stream antigravity validation error.
func TestMidStreamAntigravityValidationHonorsContinueRule(t *testing.T) {
	const model = "merge-continue-model"
	verr := &Error{HTTPStatus: http.StatusForbidden, Message: issue9029ValidationRPCBody}
	executor := &issue9029TestExecutor{streamFn: func(context.Context, *Auth, ex.Request, ex.Options) (*ex.StreamResult, error) {
		ch := make(chan ex.StreamChunk, 2)
		ch <- ex.StreamChunk{Payload: []byte("first")}
		ch <- ex.StreamChunk{Err: verr}
		close(ch)
		return &ex.StreamResult{Chunks: ch}, nil
	}}
	m := NewManager(nil, &FillFirstSelector{}, nil)
	m.SetConfig(&internalconfig.Config{OAuthRequestScopedErrors: map[string][]internalconfig.RequestScopedErrorRule{"antigravity": {{Status: 403, Match: []string{"VALIDATION_REQUIRED"}, Action: RequestScopedActionContinue}}}})
	m.RegisterExecutor(executor)
	registry.GetGlobalRegistry().RegisterClient("merge-continue", "antigravity", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient("merge-continue") })
	if _, err := m.Register(context.Background(), &Auth{ID: "merge-continue", Provider: "antigravity", Status: StatusActive, Attributes: map[string]string{AttributeAuthKind: AuthKindOAuth}}); err != nil {
		t.Fatal(err)
	}
	res, err := m.ExecuteStream(context.Background(), []string{"antigravity"}, ex.Request{Model: model}, ex.Options{Stream: true})
	if err != nil {
		t.Fatal(err)
	}
	var last error
	for c := range res.Chunks {
		if c.Err != nil {
			last = c.Err
		}
	}
	if last == nil || !IsRequestScopedContinueError(last) {
		t.Fatalf("mid-stream error is not marked continue: %v", last)
	}
}

// Two models of one session on one credential; an in-flight success must not erase the session's mark.
func TestInFlightSuccessKeepsCrossAccountPin(t *testing.T) {
	sel := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &FillFirstSelector{}, TTL: time.Hour})
	t.Cleanup(sel.Stop)
	mk := func(id string) *Auth {
		return &Auth{ID: id, Provider: "antigravity", Status: StatusActive, Metadata: map[string]any{"access_token": id}}
	}
	a, b, d := mk("a"), mk("b"), mk("d")
	pick := func(model string, auths ...*Auth) (*Auth, ex.Options, error) {
		o := ex.Options{Headers: http.Header{"X-Session-Id": {"s1"}}, Metadata: map[string]any{}}
		p, err := sel.Pick(context.Background(), "antigravity", model, o, auths)
		return p, o, err
	}
	done := func(id, model string, o ex.Options) {
		sel.OnResult(Result{AuthID: id, Provider: "antigravity", Model: model, Success: true, Options: o})
	}
	p, o1, err := pick("m", b)
	if err != nil || p.ID != "b" {
		t.Fatal(p, err)
	}
	// Same session is marked as having crossed accounts while the first request is running.
	sel.cache.MarkSessionCrossAccountForScopeAndAuth("", "b", "header:s1")
	if _, xa, _ := sel.cache.GetWithState("antigravity::header:s1::m"); !xa {
		t.Fatal("setup: mark not applied")
	}
	done("b", "m", o1)
	p, _, err = pick("m", a, d)
	if err == nil {
		t.Errorf("cross-account session moved to %s", p.ID)
	}
}
