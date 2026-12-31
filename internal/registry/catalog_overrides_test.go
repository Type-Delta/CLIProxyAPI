package registry

import "testing"

func TestApplyModelOverridesSparseAndCloned(t *testing.T) {
	name := "Edited"
	context := 123
	overrides := map[string]ModelOverride{"public": {DisplayName: &name, MaxContextLength: &context}}
	sources := CatalogSources{Overrides: overrides}
	base := &ModelInfo{ID: "public", DisplayName: "Original", ContextLength: 10, MaxContextLength: 10}
	result := sources.ApplyModelOverrides([]*ModelInfo{base})
	if result[0] == base || result[0].DisplayName != name || result[0].ContextLength != context || result[0].MaxContextLength != context {
		t.Fatalf("unexpected override result: %+v", result[0])
	}
	if base.DisplayName != "Original" || base.ContextLength != 10 {
		t.Fatalf("base model mutated: %+v", base)
	}
}

func TestApplyModelOverridesMergesPartialThinkingSupport(t *testing.T) {
	levels := []string{"high"}
	zeroAllowed := false
	sources := CatalogSources{
		Overrides: map[string]ModelOverride{
			"public": {
				Thinking: &ThinkingSupportOverride{
					Levels:      &levels,
					ZeroAllowed: &zeroAllowed,
				},
			},
		},
	}
	base := &ModelInfo{
		ID: "public",
		Thinking: &ThinkingSupport{
			Modes:          []string{"adaptive"},
			Min:            1024,
			Max:            64000,
			ZeroAllowed:    true,
			DynamicAllowed: true,
			DisableType:    "between_tools",
			Levels:         []string{"low", "medium", "high"},
		},
	}
	result := sources.ApplyModelOverrides([]*ModelInfo{base})
	got := result[0].Thinking
	if got == nil {
		t.Fatal("expected merged ThinkingSupport")
	}
	if len(got.Levels) != 1 || got.Levels[0] != "high" {
		t.Fatalf("levels = %v, want [high]", got.Levels)
	}
	if got.ZeroAllowed {
		t.Fatal("zero_allowed = true, want false")
	}
	if got.Min != 1024 || got.Max != 64000 || !got.DynamicAllowed || got.DisableType != "between_tools" || len(got.Modes) != 1 || got.Modes[0] != "adaptive" {
		t.Fatalf("sibling thinking fields were not preserved: %+v", got)
	}
	if !base.Thinking.ZeroAllowed || len(base.Thinking.Levels) != 3 {
		t.Fatalf("base thinking mutated: %+v", base.Thinking)
	}
}
