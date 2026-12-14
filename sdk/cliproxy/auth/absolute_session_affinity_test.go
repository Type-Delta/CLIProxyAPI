package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/routing"
)

func TestAbsoluteSessionAffinityBindsOAuthAntigravityWithoutFallback(t *testing.T) {
	selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback:        &RoundRobinSelector{},
		TTL:             time.Nanosecond,
		Absolute:        true,
		AbsoluteTargets: []string{"oauth-antigravity"},
	})
	defer selector.Stop()

	first := &Auth{ID: "ag-oauth-1", Provider: "antigravity", Attributes: map[string]string{AttributeAuthKind: AuthKindOAuth}}
	second := &Auth{ID: "ag-oauth-2", Provider: "antigravity", Attributes: map[string]string{AttributeAuthKind: AuthKindOAuth}}
	opts := cliproxyexecutor.Options{Headers: http.Header{"X-Session-ID": {"asa-session"}}, Metadata: map[string]any{}}
	picked, errPick := selector.Pick(context.Background(), "antigravity", "gemini-test", opts, []*Auth{first, second})
	if errPick != nil || picked == nil {
		t.Fatalf("first Pick() = %v, %v", picked, errPick)
	}
	if picked.ID != first.ID {
		t.Fatalf("first auth = %q, want %q", picked.ID, first.ID)
	}
	selector.OnResult(Result{AuthID: picked.ID, Success: true, Options: opts})

	secondPick, errSecond := selector.Pick(context.Background(), "antigravity", "gemini-test", opts, []*Auth{first, second})
	if errSecond != nil || secondPick == nil || secondPick.ID != first.ID {
		t.Fatalf("second Pick() = %v, %v, want %q", secondPick, errSecond, first.ID)
	}

	first.Unavailable = true
	_, errUnavailable := selector.Pick(context.Background(), "antigravity", "gemini-test", opts, []*Auth{first, second})
	if errUnavailable == nil || !strings.Contains(errUnavailable.Error(), "refusing failover") {
		t.Fatalf("unavailable bound credential error = %v, want refusing failover", errUnavailable)
	}

	selector.InvalidateAuth(first.ID)
	_, errDeleted := selector.Pick(context.Background(), "antigravity", "gemini-test", opts, []*Auth{second})
	if errDeleted == nil || !strings.Contains(errDeleted.Error(), "no longer exists") {
		t.Fatalf("deleted bound credential error = %v, want no longer exists", errDeleted)
	}
}

func TestAbsoluteSessionAffinitySkipsNonTargetCredentials(t *testing.T) {
	selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback:        &RoundRobinSelector{},
		Absolute:        true,
		AbsoluteTargets: []string{"oauth-antigravity"},
	})
	defer selector.Stop()

	apiKey := &Auth{ID: "ag-api-key", Provider: "antigravity", Attributes: map[string]string{AttributeAuthKind: AuthKindAPIKey}}
	oauth := &Auth{ID: "ag-oauth", Provider: "antigravity", Attributes: map[string]string{AttributeAuthKind: AuthKindOAuth}}
	opts := cliproxyexecutor.Options{Headers: http.Header{"X-Session-ID": {"target-session"}}, Metadata: map[string]any{}}
	picked, errPick := selector.Pick(context.Background(), "antigravity", "gemini-test", opts, []*Auth{apiKey, oauth})
	if errPick != nil || picked == nil || picked.ID != oauth.ID {
		t.Fatalf("Pick() = %v, %v, want %q", picked, errPick, oauth.ID)
	}
}

func TestAbsoluteSessionAffinityTraceAndDryRunMatchLiveBinding(t *testing.T) {
	const provider = "asa-e2e"
	const plainProvider = "asa-plain-e2e"
	const model = "asa-e2e-model"
	affinity := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback:        &FillFirstSelector{},
		TTL:             time.Hour,
		Absolute:        true,
		AbsoluteTargets: []string{"oauth-" + provider},
		AbsoluteOnly:    true,
	})
	defer affinity.Stop()
	manager := NewManager(nil, affinity, nil)
	manager.RegisterExecutor(schedulerTestExecutor{provider: provider})
	manager.RegisterExecutor(schedulerTestExecutor{provider: plainProvider})
	oauth := map[string]string{AttributeAuthKind: AuthKindOAuth}
	for _, a := range []*Auth{
		{ID: "asa-a", Provider: provider, Status: StatusActive, Attributes: oauth},
		{ID: "asa-b", Provider: provider, Status: StatusActive, Attributes: oauth},
		{ID: "plain-a", Provider: plainProvider, Status: StatusActive, Attributes: oauth},
		{ID: "plain-b", Provider: plainProvider, Status: StatusActive, Attributes: oauth},
	} {
		if _, err := manager.Register(WithSkipPersist(context.Background()), a); err != nil {
			t.Fatal(err)
		}
		// Each provider serves its own model so routing never treats the request as mixed.
		registry.GetGlobalRegistry().RegisterClient(a.ID, a.Provider, []*registry.ModelInfo{{ID: a.Provider + "-" + model}})
		id := a.ID
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}
	opts := func() cliproxyexecutor.Options {
		return cliproxyexecutor.Options{Headers: http.Header{"X-Session-Id": {"asa-trace"}}, Metadata: map[string]any{}}
	}
	pick := func(p string) (*Auth, *routing.Trace, error) {
		ctx, holder := routing.WithTraceHolder(context.Background())
		o := opts()
		selected, _, err := manager.pickNext(ctx, p, p+"-"+model, o, nil)
		if selected != nil {
			affinity.OnResult(Result{AuthID: selected.ID, Success: true, Options: o})
		}
		return selected, holder.Last(), err
	}

	first, trace, err := pick(provider)
	if err != nil || first == nil {
		t.Fatalf("first pick=%v err=%v", first, err)
	}
	if trace == nil || !trace.Affinity.Absolute || trace.Affinity.State != routing.AffinityNew {
		t.Fatalf("first trace affinity=%+v", trace.Affinity)
	}
	second, trace, err := pick(provider)
	if err != nil || second == nil || second.ID != first.ID {
		t.Fatalf("second pick=%v err=%v want %s", second, err, first.ID)
	}
	if !trace.Affinity.Absolute || trace.Affinity.State != routing.AffinityKept || trace.DecidedBy != routing.DecidedByAffinity ||
		trace.Affinity.Bound < 0 || trace.Candidates[trace.Affinity.Bound].ID != first.ID || trace.Affinity.BoundAtMs == 0 {
		t.Fatalf("second trace=%+v affinity=%+v", trace, trace.Affinity)
	}

	dry, err := manager.DryRunRouteWithProjection(context.Background(), routing.DryRunRequest{Model: provider + "-" + model, SessionID: "asa-trace"})
	if err != nil || dry.Error != nil || dry.Trace.Pick < 0 || dry.Trace.Candidates[dry.Trace.Pick].ID != first.ID {
		t.Fatalf("dry run=%+v err=%v", dry, err)
	}
	if !dry.Trace.Affinity.Absolute || dry.Trace.Affinity.State != routing.AffinityKept {
		t.Fatalf("dry run affinity=%+v", dry.Trace.Affinity)
	}

	plain, trace, err := pick(plainProvider)
	if err != nil || plain == nil {
		t.Fatalf("plain pick=%v err=%v", plain, err)
	}
	if trace.Affinity.Absolute || trace.Affinity.State != routing.AffinityOff || affinity.cache.Len() != 0 {
		t.Fatalf("absolute-only selector applied regular affinity: affinity=%+v cache=%d", trace.Affinity, affinity.cache.Len())
	}

	bound, _ := manager.GetByID(first.ID)
	bound.Disabled = true
	if _, err := manager.Update(WithSkipPersist(context.Background()), bound); err != nil {
		t.Fatal(err)
	}
	dry, err = manager.DryRunRouteWithProjection(context.Background(), routing.DryRunRequest{Model: provider + "-" + model, SessionID: "asa-trace"})
	if err != nil || dry.Error == nil || dry.Trace.Affinity.State != routing.AffinityRefused {
		t.Fatalf("dry run after disable=%+v err=%v", dry, err)
	}
	if _, trace, err = pick(provider); err == nil || trace.Affinity.State != routing.AffinityRefused {
		t.Fatalf("live pick after disable err=%v affinity=%+v", err, trace.Affinity)
	}
}

func TestAbsoluteSessionAffinityTargetsAcceptCredentialTypes(t *testing.T) {
	targets := normalizeAbsoluteAffinityTargets([]string{" OAuth-Codex ", "apikey-claude", "bogus", "oauth-"})
	if len(targets) != 2 {
		t.Fatalf("targets=%v", targets)
	}
	codex := &Auth{ID: "c", Provider: "codex", Attributes: map[string]string{AttributeAuthKind: AuthKindOAuth}}
	claudeOAuth := &Auth{ID: "o", Provider: "claude", Attributes: map[string]string{AttributeAuthKind: AuthKindOAuth}}
	if !isAbsoluteAffinityTarget(codex, targets) || isAbsoluteAffinityTarget(claudeOAuth, targets) {
		t.Fatal("target matching ignored credential kind or provider")
	}
}

func TestAbsoluteSessionAffinityKeepsHashSessionAcrossTurns(t *testing.T) {
	selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback:        &RoundRobinSelector{},
		Absolute:        true,
		AbsoluteTargets: []string{"oauth-antigravity"},
		AbsoluteOnly:    true,
	})
	defer selector.Stop()

	oauth := map[string]string{AttributeAuthKind: AuthKindOAuth}
	auths := []*Auth{{ID: "ag-1", Provider: "antigravity", Attributes: oauth}, {ID: "ag-2", Provider: "antigravity", Attributes: oauth}}
	// Gemini clients such as the Antigravity app send no session ID; CPA hashes the conversation start.
	turn1 := []byte(`{"systemInstruction":{"parts":[{"text":"sys"}]},"contents":[{"role":"user","parts":[{"text":"hello"}]}]}`)
	turn2 := []byte(`{"systemInstruction":{"parts":[{"text":"sys"}]},"contents":[{"role":"user","parts":[{"text":"hello"}]},{"role":"model","parts":[{"text":"hi"}]},{"role":"user","parts":[{"text":"next"}]}]}`)
	pick := func(payload []byte) string {
		t.Helper()
		opts := cliproxyexecutor.Options{OriginalRequest: payload, Metadata: map[string]any{}}
		picked, err := selector.Pick(context.Background(), "antigravity", "gemini-test", opts, auths)
		if err != nil || picked == nil {
			t.Fatalf("Pick() = %v, %v", picked, err)
		}
		selector.OnResult(Result{AuthID: picked.ID, Success: true, Options: opts})
		return picked.ID
	}
	first := pick(turn1)
	for i := 0; i < 3; i++ {
		if got := pick(turn2); got != first {
			t.Fatalf("turn 2 pick %d = %s, want session bound to %s", i, got, first)
		}
	}
}

func TestAbsoluteSessionAffinityMixedProviderBindsOnlyTargetPicks(t *testing.T) {
	selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback:        &FillFirstSelector{},
		Absolute:        true,
		AbsoluteTargets: []string{"oauth-antigravity"},
		AbsoluteOnly:    true,
	})
	defer selector.Stop()

	claude := &Auth{ID: "a-claude", Provider: "claude", Attributes: map[string]string{AttributeAuthKind: AuthKindAPIKey}}
	agy := &Auth{ID: "b-agy", Provider: "antigravity", Attributes: map[string]string{AttributeAuthKind: AuthKindOAuth}}
	pick := func(session string, auths ...*Auth) (*Auth, cliproxyexecutor.Options, error) {
		opts := cliproxyexecutor.Options{Headers: http.Header{"X-Session-ID": {session}}, Metadata: map[string]any{}}
		picked, err := selector.Pick(context.Background(), "mixed", "shared-model", opts, auths)
		return picked, opts, err
	}

	// The strategy picks a non-target credential: no binding, routing stays free.
	picked, opts, err := pick("mixed-session", claude, agy)
	if err != nil || picked.ID != claude.ID || opts.Metadata[cliproxyexecutor.AbsoluteSessionAffinityMetadataKey] != nil {
		t.Fatalf("non-target pick = %v, %v, metadata %v", picked, err, opts.Metadata)
	}
	// The strategy picks a target credential: the session binds once the request is accepted.
	if picked, opts, err = pick("mixed-session", agy); err != nil || picked.ID != agy.ID || opts.Metadata[cliproxyexecutor.AbsoluteSessionAffinityMetadataKey] == nil {
		t.Fatalf("target pick = %v, %v, metadata %v", picked, err, opts.Metadata)
	}
	selector.OnResult(Result{AuthID: agy.ID, Success: true, Options: opts})
	// The binding now outranks the strategy, which would prefer the Claude credential.
	if picked, _, err = pick("mixed-session", claude, agy); err != nil || picked.ID != agy.ID {
		t.Fatalf("bound pick = %v, %v, want %q", picked, err, agy.ID)
	}
	// The same binding applies when the model routes through Antigravity alone.
	opts = cliproxyexecutor.Options{Headers: http.Header{"X-Session-ID": {"mixed-session"}}, Metadata: map[string]any{}}
	second := &Auth{ID: "a-agy", Provider: "antigravity", Attributes: map[string]string{AttributeAuthKind: AuthKindOAuth}}
	if picked, err = selector.Pick(context.Background(), "antigravity", "shared-model", opts, []*Auth{second, agy}); err != nil || picked.ID != agy.ID {
		t.Fatalf("single-provider pick = %v, %v, want %q", picked, err, agy.ID)
	}
	agy.Unavailable = true
	if _, _, err = pick("mixed-session", claude, agy); err == nil || !strings.Contains(err.Error(), "refusing failover") {
		t.Fatalf("unavailable bound credential error = %v, want refusing failover", err)
	}
}

func TestAbsoluteSessionAffinityMixedProviderTraceAndDryRun(t *testing.T) {
	const target = "asa-mix-target"
	const plain = "asa-mix-plain"
	const model = "asa-mix-model"
	affinity := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback:        &FillFirstSelector{},
		TTL:             time.Hour,
		Absolute:        true,
		AbsoluteTargets: []string{"oauth-" + target},
		AbsoluteOnly:    true,
	})
	defer affinity.Stop()
	manager := NewManager(nil, affinity, nil)
	manager.RegisterExecutor(schedulerTestExecutor{provider: target})
	manager.RegisterExecutor(schedulerTestExecutor{provider: plain})
	oauth := map[string]string{AttributeAuthKind: AuthKindOAuth}
	for _, a := range []*Auth{
		{ID: "mix-a-plain", Provider: plain, Status: StatusActive, Attributes: oauth},
		{ID: "mix-b-target", Provider: target, Status: StatusActive, Attributes: oauth},
	} {
		if _, err := manager.Register(WithSkipPersist(context.Background()), a); err != nil {
			t.Fatal(err)
		}
		registry.GetGlobalRegistry().RegisterClient(a.ID, a.Provider, []*registry.ModelInfo{{ID: model}})
		id := a.ID
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}
	pick := func() (*Auth, *routing.Trace, error) {
		ctx, holder := routing.WithTraceHolder(context.Background())
		opts := cliproxyexecutor.Options{Headers: http.Header{"X-Session-Id": {"asa-mix"}}, Metadata: map[string]any{}}
		selected, _, _, err := manager.pickNextMixed(ctx, []string{plain, target}, model, opts, nil)
		if selected != nil {
			affinity.OnResult(Result{AuthID: selected.ID, Success: true, Options: opts})
		}
		return selected, holder.Last(), err
	}
	dryRun := func() *DryRunProjection {
		dry, err := manager.DryRunRouteWithProjection(context.Background(), routing.DryRunRequest{Model: model, SessionID: "asa-mix"})
		if err != nil || dry.Error != nil {
			t.Fatalf("dry run=%+v err=%v", dry, err)
		}
		return dry
	}
	setDisabled := func(id string, disabled bool) {
		a, _ := manager.GetByID(id)
		a.Disabled = disabled
		if _, err := manager.Update(WithSkipPersist(context.Background()), a); err != nil {
			t.Fatal(err)
		}
	}

	if dry := dryRun(); dry.Trace.Candidates[dry.Trace.Pick].ID != "mix-a-plain" || dry.Trace.Affinity.Absolute {
		t.Fatalf("unbound dry run pick=%d affinity=%+v", dry.Trace.Pick, dry.Trace.Affinity)
	}
	if selected, trace, err := pick(); err != nil || selected.ID != "mix-a-plain" || trace.Affinity.Absolute {
		t.Fatalf("non-target pick=%v err=%v affinity=%+v", selected, err, trace.Affinity)
	}

	setDisabled("mix-a-plain", true)
	if dry := dryRun(); dry.Trace.Candidates[dry.Trace.Pick].ID != "mix-b-target" || !dry.Trace.Affinity.Absolute || dry.Trace.Affinity.State != routing.AffinityNew {
		t.Fatalf("target dry run pick=%d affinity=%+v", dry.Trace.Pick, dry.Trace.Affinity)
	}
	if selected, trace, err := pick(); err != nil || selected.ID != "mix-b-target" || !trace.Affinity.Absolute || trace.Affinity.State != routing.AffinityNew {
		t.Fatalf("target pick=%v err=%v affinity=%+v", selected, err, trace.Affinity)
	}

	setDisabled("mix-a-plain", false)
	if selected, trace, err := pick(); err != nil || selected.ID != "mix-b-target" || trace.Affinity.State != routing.AffinityKept || trace.DecidedBy != routing.DecidedByAffinity {
		t.Fatalf("bound pick=%v err=%v trace=%+v", selected, err, trace)
	}
	if dry := dryRun(); dry.Trace.Candidates[dry.Trace.Pick].ID != "mix-b-target" || dry.Trace.Affinity.State != routing.AffinityKept {
		t.Fatalf("bound dry run pick=%d affinity=%+v", dry.Trace.Pick, dry.Trace.Affinity)
	}
}

type asaRejectingExecutor struct {
	schedulerTestExecutor
	reject *bool
}

func (e asaRejectingExecutor) Execute(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	if *e.reject {
		return cliproxyexecutor.Response{}, &Error{Code: "rejected", Message: "endpoint not allowed", HTTPStatus: http.StatusBadRequest}
	}
	return cliproxyexecutor.Response{}, nil
}

func TestAbsoluteSessionAffinityBindsOnlyAcceptedRequests(t *testing.T) {
	const provider = "asa-accept"
	const model = "asa-accept-model"
	affinity := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback:        &RoundRobinSelector{},
		TTL:             time.Hour,
		Absolute:        true,
		AbsoluteTargets: []string{"oauth-" + provider},
		AbsoluteOnly:    true,
	})
	defer affinity.Stop()
	reject := true
	manager := NewManager(nil, affinity, nil)
	manager.RegisterExecutor(asaRejectingExecutor{schedulerTestExecutor{provider: provider}, &reject})
	oauth := map[string]string{AttributeAuthKind: AuthKindOAuth}
	for _, a := range []*Auth{
		{ID: "accept-a", Provider: provider, Status: StatusActive, Attributes: oauth},
		{ID: "accept-b", Provider: provider, Status: StatusActive, Attributes: oauth},
	} {
		if _, err := manager.Register(WithSkipPersist(context.Background()), a); err != nil {
			t.Fatal(err)
		}
		registry.GetGlobalRegistry().RegisterClient(a.ID, a.Provider, []*registry.ModelInfo{{ID: model}})
		id := a.ID
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}
	execute := func() error {
		opts := cliproxyexecutor.Options{Headers: http.Header{"X-Session-Id": {"asa-accept"}}, Metadata: map[string]any{}}
		_, err := manager.Execute(context.Background(), []string{provider}, cliproxyexecutor.Request{Model: model}, opts)
		return err
	}

	if err := execute(); err == nil {
		t.Fatal("rejected request succeeded")
	}
	if n := affinity.absoluteCache.Len(); n != 0 {
		t.Fatalf("rejected request left %d ASA bindings", n)
	}
	reject = false
	if err := execute(); err != nil {
		t.Fatalf("accepted request err=%v", err)
	}
	if n := affinity.absoluteCache.Len(); n == 0 {
		t.Fatal("accepted request left no ASA binding")
	}
}

// A cooling bound credential is filtered out of the selector pool by the manager;
// ASA must still report it as unavailable (503), not deleted (410).
func TestAbsoluteSessionAffinityCoolingBoundCredentialIsUnavailableNotDeleted(t *testing.T) {
	const provider = "asa-cooling"
	const model = "asa-cooling-model"
	affinity := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback:        &FillFirstSelector{},
		TTL:             time.Hour,
		Absolute:        true,
		AbsoluteTargets: []string{"oauth-" + provider},
		AbsoluteOnly:    true,
	})
	defer affinity.Stop()
	manager := NewManager(nil, affinity, nil)
	manager.RegisterExecutor(schedulerTestExecutor{provider: provider})
	oauth := map[string]string{AttributeAuthKind: AuthKindOAuth}
	for _, a := range []*Auth{
		{ID: "cool-a", Provider: provider, Status: StatusActive, Attributes: oauth},
		{ID: "cool-b", Provider: provider, Status: StatusActive, Attributes: oauth},
	} {
		if _, err := manager.Register(WithSkipPersist(context.Background()), a); err != nil {
			t.Fatal(err)
		}
		registry.GetGlobalRegistry().RegisterClient(a.ID, a.Provider, []*registry.ModelInfo{{ID: model}})
		id := a.ID
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}
	pick := func() (*Auth, error) {
		o := cliproxyexecutor.Options{Headers: http.Header{"X-Session-Id": {"asa-cooling"}}, Metadata: map[string]any{}}
		selected, _, err := manager.pickNext(context.Background(), provider, model, o, nil)
		if selected != nil {
			affinity.OnResult(Result{AuthID: selected.ID, Success: true, Options: o})
		}
		return selected, err
	}
	wantCode := func(label string, err error, code string, status int) {
		t.Helper()
		var authErr *Error
		if !errors.As(err, &authErr) || authErr.Code != code || authErr.HTTPStatus != status {
			t.Fatalf("%s err=%v, want %s (%d)", label, err, code, status)
		}
	}

	bound, err := pick()
	if err != nil || bound == nil {
		t.Fatalf("first pick=%v err=%v", bound, err)
	}
	manager.MarkResult(context.Background(), Result{AuthID: bound.ID, Provider: provider, Model: model, Success: false,
		Error: &Error{Code: "not_found", Message: "Requested entity was not found.", HTTPStatus: http.StatusNotFound}})

	_, err = pick()
	wantCode("cooling pick", err, "session_absolute_auth_unavailable", http.StatusServiceUnavailable)
	dry, errDry := manager.DryRunRouteWithProjection(context.Background(), routing.DryRunRequest{Model: model, SessionID: "asa-cooling"})
	if errDry != nil {
		t.Fatal(errDry)
	}
	wantCode("cooling dry run", dry.Error, "session_absolute_auth_unavailable", http.StatusServiceUnavailable)

	disabled, _ := manager.GetByID(bound.ID)
	disabled.Disabled = true
	if _, err := manager.Update(WithSkipPersist(context.Background()), disabled); err != nil {
		t.Fatal(err)
	}
	_, err = pick()
	wantCode("disabled pick", err, "session_absolute_auth_unavailable", http.StatusServiceUnavailable)

	manager.Remove(context.Background(), bound.ID)
	_, err = pick()
	wantCode("deleted pick", err, "session_absolute_credential_deleted", http.StatusGone)
}

// Executors that classify a 404 as transient attach RetryAfter; it replaces the 12-hour default.
func TestNotFoundRetryAfterShortensModelCooldown(t *testing.T) {
	const provider = "notfound-retry"
	const model = "notfound-retry-model"
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	if _, err := manager.Register(WithSkipPersist(context.Background()), &Auth{ID: "nf-a", Provider: provider, Status: StatusActive}); err != nil {
		t.Fatal(err)
	}
	mark := func(retryAfter *time.Duration) time.Duration {
		manager.MarkResult(context.Background(), Result{AuthID: "nf-a", Provider: provider, Model: model, Success: false, RetryAfter: retryAfter,
			Error: &Error{Code: "not_found", Message: "Requested entity was not found.", HTTPStatus: http.StatusNotFound}})
		updated, _ := manager.GetByID("nf-a")
		state := updated.ModelStates[model]
		if state == nil {
			t.Fatal("missing model state")
		}
		return time.Until(state.NextRetryAfter)
	}
	short := 30 * time.Second
	if got := mark(&short); got <= 0 || got > short {
		t.Fatalf("cooldown with RetryAfter = %s, want <= %s", got, short)
	}
	if got := mark(nil); got < 11*time.Hour {
		t.Fatalf("cooldown without RetryAfter = %s, want 12h default", got)
	}
}
