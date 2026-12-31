package models

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
)

func TestCodexClientCatalogAppliesOverrideInstructionsForNonGPTModel(t *testing.T) {
	reg := registry.GetGlobalRegistry()
	const clientID = "codex-override-non-gpt-test"
	const modelID = "claude-custom-override-test"
	const customInstructions = "You are a specialized non-GPT model via Codex."

	reg.RegisterClient(clientID, "claude", []*registry.ModelInfo{
		{
			ID:                      modelID,
			DisplayName:             "Claude Custom Override",
			CodexInstructions:       customInstructions,
			CodexInstructionsSource: "override",
		},
	})
	t.Cleanup(func() { reg.UnregisterClient(clientID) })

	resp := BuildResponse(
		[]map[string]any{{"id": modelID, "display_name": "Claude Custom Override"}},
		func(string) []string { return []string{"claude"} },
		false,
	)
	modelsList, _ := resp["models"].([]map[string]any)
	if len(modelsList) != 1 {
		t.Fatalf("expected 1 model, got %d", len(modelsList))
	}
	if got := stringModelValue(modelsList[0], "base_instructions"); got != customInstructions {
		t.Fatalf("base_instructions = %q, want %q", got, customInstructions)
	}
	messages, _ := modelsList[0]["model_messages"].(map[string]any)
	if got := stringModelValue(messages, "instructions_template"); got != customInstructions {
		t.Fatalf("instructions_template = %q, want %q", got, customInstructions)
	}
}
