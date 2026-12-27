package auth

import (
	"context"
	"reflect"
	"testing"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/routing"
)

func TestClientKeyRuleAppliesToOneKeyOnly(t *testing.T) {
	const model = "client-key-exclusion-model"
	benchmark, other := internalconfig.APIKeyID("benchmark"), internalconfig.APIKeyID("other")
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	manager.RegisterExecutor(&refreshMockExecutor{id: "claude"})
	for _, auth := range []*Auth{
		{ID: "exclusion-first", Provider: "claude", Status: StatusActive, Attributes: map[string]string{"priority": "10"}},
		{ID: "exclusion-second", Provider: "claude", Status: StatusActive},
	} {
		registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })
		if _, err := manager.Register(context.Background(), auth); err != nil {
			t.Fatal(err)
		}
	}
	pick := func(keyID string) (string, *routing.Trace, error) {
		ctx, holder := routing.WithTraceHolder(context.Background())
		auth, _, err := manager.pickNext(ctx, "claude", model, cliproxyexecutor.Options{
			Metadata: map[string]any{cliproxyexecutor.ClientKeyIDMetadataKey: keyID}}, nil)
		if err != nil {
			return "", holder.Last(), err
		}
		return auth.ID, holder.Last(), nil
	}
	rule := &ClientKeyRule{Builtin: routing.BuiltinBenchmark, Name: "claude only",
		Rejects: func(provider, id string) bool { return provider != "claude" || id == "exclusion-first" }}
	manager.SetClientKeyRule(benchmark, func(string) *ClientKeyRule { return rule })
	got, trace, err := pick(benchmark)
	if err != nil || got != "exclusion-second" {
		t.Fatalf("benchmark key picked %q, %v", got, err)
	}
	for _, candidate := range trace.Candidates {
		if want := map[bool]string{true: routing.GateRule}[candidate.ID == "exclusion-first"]; candidate.Gate != want {
			t.Errorf("%s gate = %q, want %q", candidate.ID, candidate.Gate, want)
		}
	}
	want := routing.RuleTrace{Index: -1, Builtin: routing.BuiltinBenchmark, Name: "claude only", Targets: []int{}, Rejects: []int{0}, Status: routing.RuleApplied}
	if trace.Rules == nil || trace.Rules.Applied != -1 || len(trace.Rules.Matched) != 1 || !reflect.DeepEqual(trace.Rules.Matched[0], want) {
		t.Errorf("rules = %+v, want the benchmark rule", trace.Rules)
	}
	if got, trace, err = pick(other); trace.Rules != nil {
		t.Errorf("other key has rules %+v", trace.Rules)
	}
	if err != nil || got != "exclusion-first" {
		t.Fatalf("other key picked %q, %v", got, err)
	}
	rule = &ClientKeyRule{Rejects: func(string, string) bool { return true }}
	if got, _, err = pick(benchmark); err == nil {
		t.Fatalf("a fully excluded key picked %q", got)
	}
	if manager.useSchedulerFastPath(benchmark) {
		t.Error("an active rule must leave the scheduler fast path")
	}
	if !manager.useSchedulerFastPath("other") {
		t.Error("a rule must not slow down other client keys")
	}
	rule = nil
	if got, _, err = pick(benchmark); err != nil || got != "exclusion-first" {
		t.Fatalf("without a rule picked %q, %v", got, err)
	}
	manager.SetClientKeyRule("", nil)
	if !manager.useSchedulerFastPath(benchmark) {
		t.Error("a key without a rule must use the scheduler fast path")
	}
	if got, _, err = pick(benchmark); err != nil || got != "exclusion-first" {
		t.Fatalf("after removal picked %q, %v", got, err)
	}
}

func TestClientKeyRuleDependsOnTheRequestedModel(t *testing.T) {
	key := internalconfig.APIKeyID("benchmark")
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	for _, auth := range []*Auth{
		{ID: "model-rule-a", Provider: "claude", Status: StatusActive, Attributes: map[string]string{"priority": "10"}},
		{ID: "model-rule-b", Provider: "claude", Status: StatusActive},
	} {
		registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "model-one"}, {ID: "model-two"}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })
		if _, err := manager.Register(context.Background(), auth); err != nil {
			t.Fatal(err)
		}
	}
	manager.RegisterExecutor(&refreshMockExecutor{id: "claude"})
	manager.SetClientKeyRule(key, func(model string) *ClientKeyRule {
		if model != "model-two" {
			return nil
		}
		return &ClientKeyRule{Builtin: routing.BuiltinBenchmark, Rejects: func(_, id string) bool { return id == "model-rule-a" }}
	})
	for model, want := range map[string]string{"model-one": "model-rule-a", "model-two": "model-rule-b"} {
		auth, _, err := manager.pickNext(context.Background(), "claude", model, cliproxyexecutor.Options{Metadata: map[string]any{
			cliproxyexecutor.ClientKeyIDMetadataKey: key, cliproxyexecutor.RequestedModelMetadataKey: model}}, nil)
		if err != nil || auth.ID != want {
			t.Errorf("%s picked %v, %v, want %s", model, auth, err, want)
		}
		// Callers of the public selection may not name the model in the metadata.
		if auth, err = manager.SelectAuth(context.Background(), "claude", model, cliproxyexecutor.Options{Metadata: map[string]any{
			cliproxyexecutor.ClientKeyIDMetadataKey: key}}); err != nil || auth.ID != want {
			t.Errorf("%s selected %v, %v, want %s", model, auth, err, want)
		}
		trace, err := manager.DryRunRoute(context.Background(), routing.DryRunRequest{Model: model, KeyID: key})
		if err != nil {
			t.Fatal(err)
		}
		for _, candidate := range trace.Candidates {
			if gated := candidate.Gate == routing.GateRule; gated != (model == "model-two" && candidate.ID == "model-rule-a") {
				t.Errorf("dry run of %s: %s gate %q", model, candidate.ID, candidate.Gate)
			}
		}
	}
}
