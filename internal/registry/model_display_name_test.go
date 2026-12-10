package registry

import "testing"

func TestGenerateModelDisplayName(t *testing.T) {
	tests := []struct {
		name string
		id   string
		want string
	}{
		{name: "empty", id: "", want: ""},
		{name: "example", id: "deepseek-v4.1-flash-eco", want: "DeepSeek V4.1 Flash Eco"},
		{name: "openai acronym", id: "openai/gpt-5.5", want: "OpenAI GPT 5.5"},
		{name: "glm acronym", id: "glm-5.3-flash", want: "GLM 5.3 Flash"},
		{name: "mixed casing refinement", id: "xai-grok-4.7", want: "xAI Grok 4.7"},
		{name: "compound product", id: "minimax-m3.1-flash", want: "MiniMax M3.1 Flash"},
		{name: "underscore boundary", id: "custom_model_v2", want: "Custom Model V2"},
		{name: "whitespace trimmed", id: "  claude-sonnet-4-6  ", want: "Claude Sonnet 4 6"},
		{name: "numbers unchanged", id: "gpt-6-chat-thinking-20261210", want: "GPT 6 Chat Thinking 20261210"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := GenerateModelDisplayName(tt.id); got != tt.want {
				t.Fatalf("GenerateModelDisplayName(%q) = %q, want %q", tt.id, got, tt.want)
			}
		})
	}
}
