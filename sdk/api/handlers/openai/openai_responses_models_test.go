package openai

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
)

func TestOpenAIResponsesModelsGeneratesMissingDisplayName(t *testing.T) {
	const clientID = "openai-responses-generated-display-name-test"
	const modelID = "deepseek-v4.1-flash-eco"
	registryRef := registry.GetGlobalRegistry()
	registryRef.RegisterClient(clientID, "openai", []*registry.ModelInfo{{
		ID: modelID, Object: "model", OwnedBy: "test",
	}})
	t.Cleanup(func() {
		registryRef.UnregisterClient(clientID)
	})

	models := NewOpenAIResponsesAPIHandler(&handlers.BaseAPIHandler{}).Models()
	for _, model := range models {
		if model["id"] == modelID {
			if got := model["display_name"]; got != "DeepSeek V4.1 Flash Eco" {
				t.Fatalf("display_name = %q, want DeepSeek V4.1 Flash Eco", got)
			}
			return
		}
	}
	t.Fatalf("model %q not found in response", modelID)
}
