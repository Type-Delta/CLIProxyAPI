package helps

import (
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

func TestPayloadEffortCap(t *testing.T) {
	cfg := &config.Config{Payload: config.PayloadConfig{CapReasoningEffortAtHigh: true}}
	for _, tc := range []struct {
		protocol string
		root     string
		body     string
		want     map[string]string
	}{
		{
			protocol: "codex",
			body:     `{"reasoning":{"effort":"max"},"input":[{"type":"configuration_update","reasoning":{"effort":"xhigh"}},{"type":"configuration_update","reasoning":{"effort":"medium"}},{"type":"message","reasoning":{"effort":"max"}}]}`,
			want:     map[string]string{"reasoning.effort": "xhigh", "input.0.reasoning.effort": "xhigh", "input.1.reasoning.effort": "medium", "input.2.reasoning.effort": "max"},
		},
		{
			protocol: "claude",
			body:     `{"output_config":{"effort":"high"},"messages":[{"role":"system","output_config":{"effort":"max"}},{"role":"system","output_config":{"effort":"xhigh"}},{"role":"user","output_config":{"effort":"max"}}]}`,
			want:     map[string]string{"output_config.effort": "high", "messages.0.output_config.effort": "high", "messages.1.output_config.effort": "high", "messages.2.output_config.effort": "max"},
		},
		{
			protocol: "claude",
			body:     `{"thinking":{"budget_tokens":128000}}`,
			want:     map[string]string{"thinking.budget_tokens": "24576"},
		},
		{
			protocol: "antigravity", root: "request",
			body: `{"request":{"generationConfig":{"thinkingConfig":{"thinkingLevel":"XHIGH","thinkingBudget":32768,"includeThoughts":true}}}}`,
			want: map[string]string{"request.generationConfig.thinkingConfig.thinkingLevel": "XHIGH", "request.generationConfig.thinkingConfig.thinkingBudget": "32768", "request.generationConfig.thinkingConfig.includeThoughts": "true"},
		},
		{protocol: "gemini", body: `{"generationConfig":{"thinkingConfig":{"thinkingBudget":8192}}}`, want: map[string]string{"generationConfig.thinkingConfig.thinkingBudget": "8192"}},
		{protocol: "openai", body: `{"reasoning_effort":"max"}`, want: map[string]string{"reasoning_effort": "max"}},
		{protocol: "openai", body: `{}`, want: map[string]string{"reasoning_effort": ""}},
	} {
		t.Run(tc.protocol, func(t *testing.T) {
			got := ApplyPayloadConfigWithRoot(cfg, "model", tc.protocol, tc.root, []byte(tc.body), nil, "", "")
			for path, want := range tc.want {
				if value := ojson.GetBytesNoCopy(got, path).String(); value != want {
					t.Errorf("%s = %q, want %q", path, value, want)
				}
			}
		})
	}
}

func TestPayloadEffortCapLeavesOtherProvidersUntouched(t *testing.T) {
	cfg := &config.Config{Payload: config.PayloadConfig{CapReasoningEffortAtHigh: true}}
	for _, protocol := range []string{"openai", "gemini", "antigravity", "kimi"} {
		body := []byte(`{"reasoning_effort":"max","thinking":{"effort":"max"},"generationConfig":{"thinkingConfig":{"thinkingLevel":"XHIGH"}}}`)
		got := ApplyPayloadConfigWithRoot(cfg, "model", protocol, "", body, nil, "", "")
		if string(got) != string(body) {
			t.Errorf("protocol %s changed payload: %s", protocol, got)
		}
	}
}

func TestPayloadEffortCapPreservesFilter(t *testing.T) {
	cfg := &config.Config{Payload: config.PayloadConfig{
		CapReasoningEffortAtHigh: true,
		Filter: []config.PayloadFilterRule{{
			Models: []config.PayloadModelRule{{Name: "*", Match: []map[string]any{{"reasoning.effort": "xhigh"}}}},
			Params: []string{"reasoning.effort"},
		}},
	}}
	out := ApplyPayloadConfigWithRoot(cfg, "model", "codex", "", []byte(`{"reasoning":{"effort":"xhigh"}}`), nil, "", "")
	if ojson.GetBytesNoCopy(out, "reasoning.effort").Exists() {
		t.Fatalf("reasoning.effort survived the filter: %s", out)
	}
}
