package auth

import (
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/kvstore"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/routing"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestQABAbsoluteRelease(t *testing.T) {
	if err := kvstore.ConfigureLocal(true, filepath.Join(t.TempDir(), "kv.db")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := kvstore.ShutdownLocal(); err != nil {
			t.Error(err)
		}
	})
	for _, mode := range []string{"session", "credential"} {
		t.Run(mode, func(t *testing.T) {
			sessionID := "qa-b-asa-" + mode
			s := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &FillFirstSelector{}, TTL: time.Hour, Persistent: true, Absolute: true, AbsoluteOnly: true, AbsoluteTargets: []string{"oauth-codex"}})
			defer s.Stop()
			m := NewManager(nil, s, nil)
			a := &Auth{ID: "a", Provider: "codex", Status: StatusActive, Attributes: map[string]string{AttributeAuthKind: AuthKindOAuth}}
			b := &Auth{ID: "b", Provider: "codex", Status: StatusActive, Attributes: map[string]string{AttributeAuthKind: AuthKindOAuth}}
			opts := func() cliproxyexecutor.Options {
				return cliproxyexecutor.Options{Headers: http.Header{"X-Session-Id": {sessionID}}, Metadata: map[string]any{}}
			}
			o := opts()
			first, err := s.Pick(t.Context(), "codex", "qa-b-model", o, []*Auth{a, b})
			if err != nil || first == nil || first.ID != "a" {
				t.Fatalf("first pick %v, %v", first, err)
			}
			s.OnResult(Result{AuthID: first.ID, Success: true, Options: o})
			var release SessionAffinityInvalidationResult
			if mode == "session" {
				release = m.InvalidateSessionAffinity(sessionID)
			} else {
				release = m.InvalidateAuthSessionAffinity("a")
			}
			b.Attributes["priority"] = "10"
			next, err := s.Pick(t.Context(), "codex", "qa-b-model", opts(), []*Auth{a, b})
			if err != nil || next == nil || next.ID != "b" {
				t.Fatalf("release=%+v, next pick=%v, err=%v, want b", release, next, err)
			}

			// The released ASA key must stay gone when the persistent cache reloads.
			s.Stop()
			s = NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &FillFirstSelector{}, TTL: time.Hour, Persistent: true, Absolute: true, AbsoluteOnly: true, AbsoluteTargets: []string{"oauth-codex"}})
			defer s.Stop()
			reloaded, err := s.Pick(t.Context(), "codex", "qa-b-model", opts(), []*Auth{a, b})
			if err != nil || reloaded == nil || reloaded.ID != "b" {
				t.Fatalf("persisted release restored A: pick=%v err=%v", reloaded, err)
			}
		})
	}
}

func TestQABDryRunPerModelNever(t *testing.T) {
	const provider, model = "qa-b-provider", "qa-b-model"
	s := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &FillFirstSelector{}, TTL: time.Hour, RebindOnModels: []string{model}})
	defer s.Stop()
	m := NewManager(nil, s, nil)
	m.RegisterExecutor(schedulerTestExecutor{provider: provider})
	a := &Auth{ID: "qa-b-per-model-a", Provider: provider, Status: StatusActive}
	b := &Auth{ID: "qa-b-per-model-b", Provider: provider, Status: StatusActive}
	opts := func() cliproxyexecutor.Options {
		return cliproxyexecutor.Options{Headers: http.Header{"X-Session-Id": {"qa-b-per-model"}}, Metadata: map[string]any{}}
	}
	first, err := s.Pick(t.Context(), provider, model, opts(), []*Auth{a, b})
	if err != nil || first == nil || first.ID != a.ID {
		t.Fatalf("first pick %v, %v", first, err)
	}
	a.Unavailable = true
	a.NextRetryAfter = time.Now().Add(time.Hour)
	for _, cred := range []*Auth{a, b} {
		if _, err := m.Register(WithSkipPersist(t.Context()), cred); err != nil {
			t.Fatal(err)
		}
		reg := registry.GetGlobalRegistry()
		reg.RegisterClient(cred.ID, provider, []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { reg.UnregisterClient(cred.ID) })
	}
	dry, err := m.DryRunRouteWithProjection(t.Context(), routing.DryRunRequest{Model: model, SessionID: "qa-b-per-model"})
	if err != nil {
		t.Fatal(err)
	}
	_, _, _, liveErr := m.pickNextMixed(t.Context(), []string{provider}, model, opts(), nil)
	if liveErr == nil {
		t.Fatal("live should refuse failover")
	}
	if dry.Error == nil {
		t.Fatalf("dry run pick=%d candidates=%+v, live error=%v", dry.Trace.Pick, dry.Trace.Candidates, liveErr)
	}
}

func TestQABDryRunAntigravityCrossModel(t *testing.T) {
	const provider, originalModel, model = "antigravity", "qa-b-old-model", "qa-b-new-model"
	s := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &FillFirstSelector{}, TTL: time.Hour})
	defer s.Stop()
	m := NewManager(nil, s, nil)
	m.RegisterExecutor(schedulerTestExecutor{provider: provider})
	a := &Auth{ID: "qa-b-ag-a", Provider: provider, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	b := &Auth{ID: "qa-b-ag-b", Provider: provider, Status: StatusActive}
	opts := func() cliproxyexecutor.Options {
		return cliproxyexecutor.Options{Headers: http.Header{"X-Session-Id": {"qa-b-ag"}}, Metadata: map[string]any{}}
	}
	first, err := s.Pick(t.Context(), provider, originalModel, opts(), []*Auth{b})
	if err != nil || first == nil || first.ID != b.ID {
		t.Fatalf("first pick %v, %v", first, err)
	}
	for _, cred := range []*Auth{a, b} {
		if _, err := m.Register(WithSkipPersist(t.Context()), cred); err != nil {
			t.Fatal(err)
		}
		reg := registry.GetGlobalRegistry()
		reg.RegisterClient(cred.ID, provider, []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { reg.UnregisterClient(cred.ID) })
	}
	dry, err := m.DryRunRouteWithProjection(t.Context(), routing.DryRunRequest{Model: model, SessionID: "qa-b-ag"})
	if err != nil || dry.Trace.Pick < 0 {
		t.Fatalf("dry run: %+v, %v", dry, err)
	}
	live, _, _, liveErr := m.pickNextMixed(t.Context(), []string{provider}, model, opts(), nil)
	if liveErr != nil || live == nil || live.ID != b.ID {
		t.Fatalf("live pick=%v, err=%v, want %q", live, liveErr, b.ID)
	}
	dryID := dry.Trace.Candidates[dry.Trace.Pick].ID
	if dryID != live.ID {
		t.Fatalf("dry run=%s, live=%s", dryID, live.ID)
	}
}

func TestQABLegacyBindingUpgrade(t *testing.T) {
	if err := kvstore.ConfigureLocal(true, filepath.Join(t.TempDir(), "kv.db")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := kvstore.ShutdownLocal(); err != nil {
			t.Error(err)
		}
	})
	const provider, model, sessionID = "codex", "qa-b-model", "header:qa-b-legacy"
	// Write the pre-merge v1 entry shape, with no caller_scope field at all.
	key := provider + "::" + sessionID + "::" + model
	store, _, errOpen := kvstore.OpenPersistentMap("routing:session-affinity:v1:", 8, 64<<20)
	if errOpen != nil {
		t.Fatal(errOpen)
	}
	if store == nil {
		t.Fatal("persistent map unavailable")
	}
	doc := ojson.NewDocString(`{}`)
	if errSet := doc.Set("entry", map[string]any{
		"auth_id": "b", "aliases": []string{key}, "session_id": sessionID, "provider": provider,
		"sequence": 1, "bound_at": time.Now().Add(-time.Minute).UnixNano(), "request_id": "legacy-request", "recency": 1,
	}); errSet != nil {
		t.Fatal(errSet)
	}
	store.Set(kvstore.HashKeyPart(key), doc.Bytes(), time.Now().Add(time.Hour))
	store.Flush()
	s := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &FillFirstSelector{}, TTL: time.Hour, Persistent: true})
	defer s.Stop()
	if got, ok := s.cache.Get(provider + "::" + sessionID + "::" + model); !ok || got != "b" {
		t.Fatalf("legacy record was not restored: %q", got)
	}
	opts := cliproxyexecutor.Options{Headers: http.Header{"X-Session-Id": {"qa-b-legacy"}}, Metadata: map[string]any{cliproxyexecutor.CallerScopeMetadataKey: "caller-a"}}
	a := &Auth{ID: "a", Provider: provider, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	b := &Auth{ID: "b", Provider: provider, Status: StatusActive}
	live, err := s.Pick(t.Context(), provider, model, opts, []*Auth{a, b})
	if err != nil || live == nil {
		t.Fatalf("pick failed: %v", err)
	}
	if live.ID != "b" {
		t.Fatalf("restored b but same session now selects %q", live.ID)
	}
	s.Stop()
	s = NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &FillFirstSelector{}, TTL: time.Hour, Persistent: true})
	defer s.Stop()
	live, err = s.Pick(t.Context(), provider, model, opts, []*Auth{a, b})
	if err != nil || live == nil || live.ID != "b" {
		t.Fatalf("adopted binding was not persisted: pick=%v err=%v", live, err)
	}

	// Once adopted, the legacy group is scoped, so a second caller cannot reuse it.
	opts2 := cliproxyexecutor.Options{Headers: http.Header{"X-Session-Id": {"qa-b-legacy"}}, Metadata: map[string]any{cliproxyexecutor.CallerScopeMetadataKey: "caller-b"}}
	other, err := s.Pick(t.Context(), provider, model, opts2, []*Auth{a, b})
	if err != nil || other == nil || other.ID != "a" {
		t.Fatalf("caller-b inherited caller-a's adopted binding: %v, %v", other, err)
	}
}

func TestQABDryRunImageEligibility(t *testing.T) {
	const provider, model = "codex", "qa-b-image-base"
	m := NewManager(nil, &FillFirstSelector{}, nil)
	m.RegisterExecutor(schedulerTestExecutor{provider: provider})
	for _, cred := range []*Auth{
		{ID: "qa-b-image-a", Provider: provider, Status: StatusActive, Attributes: map[string]string{"priority": "10", AttributeCodexDisableImageGeneration: "true"}},
		{ID: "qa-b-image-b", Provider: provider, Status: StatusActive},
	} {
		if _, err := m.Register(WithSkipPersist(t.Context()), cred); err != nil {
			t.Fatal(err)
		}
		reg := registry.GetGlobalRegistry()
		reg.RegisterClient(cred.ID, provider, []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { reg.UnregisterClient(cred.ID) })
	}
	dry, err := m.DryRunRouteWithProjection(t.Context(), routing.DryRunRequest{Model: model, SourceFormat: "openai-image"})
	if err != nil || dry.Trace.Pick < 0 {
		t.Fatalf("dry run: %+v, %v", dry, err)
	}
	opts := cliproxyexecutor.Options{SourceFormat: "openai-image", Metadata: map[string]any{cliproxyexecutor.RequireImageGenerationMetadataKey: true}}
	live, _, _, liveErr := m.pickNextMixed(t.Context(), []string{provider}, model, opts, nil)
	if liveErr != nil || live == nil || live.ID != "qa-b-image-b" {
		t.Fatalf("live pick=%v, err=%v, want b", live, liveErr)
	}
	dryID := dry.Trace.Candidates[dry.Trace.Pick].ID
	if dryID != live.ID {
		t.Fatalf("dry run=%s, live=%s", dryID, live.ID)
	}
}

func TestQABDryRunOpenAIDecisionsEligibility(t *testing.T) {
	const provider, model = "qa-b-decisions-provider", "qa-b-decisions-model"
	m := NewManager(nil, &FillFirstSelector{}, nil)
	m.RegisterExecutor(schedulerTestExecutor{provider: provider})
	reg := registry.GetGlobalRegistry()
	for _, cred := range []*Auth{
		{ID: "qa-b-decisions-a", Provider: provider, Status: StatusActive},
		{ID: "qa-b-decisions-b", Provider: provider, Status: StatusActive},
	} {
		if _, err := m.Register(WithSkipPersist(t.Context()), cred); err != nil {
			t.Fatal(err)
		}
		supports := cred.ID == "qa-b-decisions-b"
		reg.RegisterClient(cred.ID, provider, []*registry.ModelInfo{{ID: model, SupportsDecisions: supports}})
		t.Cleanup(func() { reg.UnregisterClient(cred.ID) })
	}
	dry, err := m.DryRunRouteWithProjection(t.Context(), routing.DryRunRequest{Model: model, SourceFormat: "openai-decisions"})
	if err != nil {
		t.Fatal(err)
	}
	if dry.Trace.Pick < 0 || dry.Trace.Candidates[dry.Trace.Pick].ID != "qa-b-decisions-b" {
		t.Fatalf("dry run decisions pick=%d candidates=%+v, want decisions-capable b", dry.Trace.Pick, dry.Trace.Candidates)
	}
	opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAIDecisions, Metadata: map[string]any{}}
	live, _, _, liveErr := m.pickNextMixed(t.Context(), []string{provider}, model, opts, nil)
	if liveErr != nil || live == nil || live.ID != "qa-b-decisions-b" {
		t.Fatalf("live decisions pick=%v, err=%v, want b", live, liveErr)
	}
}
