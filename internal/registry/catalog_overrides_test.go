package registry

import "testing"

func TestApplyModelOverridesSparseAndCloned(t *testing.T) {
	name := "Edited"
	context := 123
	overrides := map[string]ModelOverride{"public": {DisplayName: &name, CapabilityOverride: CapabilityOverride{MaxContextLength: &context}}}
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
			"public": {CapabilityOverride: CapabilityOverride{
				Thinking: &ThinkingSupportOverride{
					Levels:      &levels,
					ZeroAllowed: &zeroAllowed,
				},
			}},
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

func TestChannelOverridesWinForTheirChannelOnly(t *testing.T) {
	all, own := 200, 100
	webSearch := true
	sources := CatalogSources{Overrides: map[string]ModelOverride{"public": {
		CapabilityOverride: CapabilityOverride{MaxContextLength: &all, WebSearch: &webSearch},
		Channels:           map[string]CapabilityOverride{"Codex": {MaxContextLength: &own}},
	}}}
	apply := func(channel string) *ModelInfo {
		base := []*ModelInfo{{ID: "public", ContextLength: 10}}
		return sources.ApplyChannelOverrides(channel, sources.ApplyModelOverrides(base))[0]
	}
	if got := apply("codex"); got.ContextLength != own || !got.SupportsWebSearch || !got.ChannelOverridden {
		t.Fatalf("codex = %+v", got)
	}
	if got := apply("claude"); got.ContextLength != all || !got.SupportsWebSearch || !got.ChannelOverridden {
		t.Fatalf("claude = %+v", got)
	}
	base := &ModelInfo{ID: "other"}
	if got := sources.ApplyChannelOverrides("codex", []*ModelInfo{base})[0]; got != base {
		t.Fatalf("model without overrides changed: %+v", got)
	}
}

func TestValidateRejectsNegativeChannelLimits(t *testing.T) {
	negative := -1
	err := CatalogSources{Overrides: map[string]ModelOverride{
		"public": {Channels: map[string]CapabilityOverride{"codex": {MaxCompletionTokens: &negative}}},
	}}.Validate()
	if err == nil || err.Error() != "models.overrides.public.channels.codex.max-completion-tokens must be non-negative" {
		t.Fatalf("error = %v", err)
	}
}

func TestPublicInfoOfChannelOverriddenModelFitsAllProviders(t *testing.T) {
	for _, overridden := range []bool{true, false} {
		reg := newTestModelRegistry()
		reg.RegisterClient("a", "codex", []*ModelInfo{{ID: "m", ContextLength: 100, MaxCompletionTokens: 50,
			SupportedInputModalities: []string{"TEXT"}, ChannelOverridden: overridden}})
		reg.RegisterClient("b", "claude", []*ModelInfo{{ID: "m", ContextLength: 900, MaxContextLength: 900,
			SupportedInputModalities: []string{"text", "image"}, ChannelOverridden: overridden}})
		got := reg.GetModelInfo("m", "")
		if !overridden {
			if got.ContextLength != 900 || len(got.SupportedInputModalities) != 2 {
				t.Fatalf("without channel overrides the last client should win: %+v", got)
			}
			continue
		}
		if got.ContextLength != 100 || got.MaxContextLength != 100 || got.MaxCompletionTokens != 50 || len(got.SupportedInputModalities) != 1 {
			t.Fatalf("public info = %+v", got)
		}
		if listed := reg.GetAvailableModelInfos(); listed[0].ContextLength != 100 {
			t.Fatalf("listed = %+v", listed[0])
		}
		// Requests keep using the values of the provider that serves them.
		if own := reg.GetModelInfo("m", "claude"); own.ContextLength != 900 || len(own.SupportedInputModalities) != 2 {
			t.Fatalf("claude info = %+v", own)
		}
		reg.UnregisterClient("a")
		if left := reg.GetModelInfo("m", ""); left.ContextLength != 900 {
			t.Fatalf("limits of a departed provider remain: %+v", left)
		}
	}
}
