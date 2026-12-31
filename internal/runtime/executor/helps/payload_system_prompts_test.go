package helps

import (
	"net/http"
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

func TestApplyPayloadSystemPromptsProtocols(t *testing.T) {
	tests := []struct {
		name, protocol, payload, wantPath, want string
	}{
		{"claude", "claude", `{"system":[{"type":"text","text":"x-anthropic-billing-header: abc"},{"type":"text","text":"caller"}]}`, "system.1.text", "policy"},
		{"responses", "responses", `{"instructions":"caller"}`, "instructions", "policy\n\ncaller"},
		{"gemini", "gemini", `{"systemInstruction":{"parts":[{"text":"caller"}]}}`, "systemInstruction.parts.0.text", "policy"},
		{"chat", "openai", `{"messages":[{"role":"user","content":"hello"}]}`, "messages.0.content", "policy"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			doc := ojson.NewDocString(tc.payload)
			rule := config.PayloadSystemPromptRule{Name: "policy", Models: []config.PayloadModelRule{{Name: "model"}}, Mode: "prepend", Content: "policy"}
			if !applyPayloadSystemPromptsDoc(doc, "", tc.protocol, "", http.Header{}, []string{"model"}, []config.PayloadSystemPromptRule{rule}, nil, nil) {
				t.Fatal("rule did not mutate payload")
			}
			if got := doc.Get(tc.wantPath).String(); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestApplyClaudeSystemPromptAppendPreservesOrderAndCacheControl(t *testing.T) {
	doc := ojson.NewDocString(`{"system":[{"type":"text","text":"x-anthropic-billing-header: abc"},{"type":"text","text":"caller","cache_control":{"type":"ephemeral"}}]}`)
	rule := config.PayloadSystemPromptRule{Name: "tail", Models: []config.PayloadModelRule{{Name: "claude-*"}}, Mode: "append", Content: "appended"}
	if !applyPayloadSystemPromptsDoc(doc, "", "claude", "", http.Header{}, []string{"claude-opus-4-6"}, []config.PayloadSystemPromptRule{rule}, nil, nil) {
		t.Fatal("rule did not mutate payload")
	}
	if got := doc.Get("system.#").Int(); got != 3 {
		t.Fatalf("block count = %d, want 3", got)
	}
	if got := doc.Get("system.1.text").String(); got != "caller" {
		t.Fatalf("system.1.text = %q, want caller", got)
	}
	if got := doc.Get("system.1.cache_control.type").String(); got != "ephemeral" {
		t.Fatalf("cache_control lost: %s", doc.String())
	}
	if got := doc.Get("system.2.text").String(); got != "appended" {
		t.Fatalf("system.2.text = %q, want appended", got)
	}
}

func TestApplyClaudeSystemPromptReplacePreservesPrefix(t *testing.T) {
	doc := ojson.NewDocString(`{"system":[{"type":"text","text":"x-anthropic-billing-header: abc"},{"type":"text","text":"You are Claude Code"},{"type":"text","text":"caller"}]}`)
	rule := config.PayloadSystemPromptRule{Name: "replace", Models: []config.PayloadModelRule{{Name: "model"}}, Mode: "replace", Content: "replacement"}
	if !applyPayloadSystemPromptsDoc(doc, "", "claude", "", http.Header{}, []string{"model"}, []config.PayloadSystemPromptRule{rule}, nil, nil) {
		t.Fatal("rule did not mutate payload")
	}
	if got := doc.Get("system.#").Int(); got != 3 {
		t.Fatalf("block count = %d, want 3", got)
	}
	if got := doc.Get("system.0.text").String(); got != "x-anthropic-billing-header: abc" {
		t.Fatalf("billing prefix changed: %q", got)
	}
	if got := doc.Get("system.2.text").String(); got != "replacement" {
		t.Fatalf("replacement = %q", got)
	}
}

func TestApplyChatSystemPromptAppendWithoutSystemInsertsAtIndexZero(t *testing.T) {
	doc := ojson.NewDocString(`{"messages":[{"role":"user","content":"hello"}]}`)
	rule := config.PayloadSystemPromptRule{Name: "append-rule", Models: []config.PayloadModelRule{{Name: "gpt-*"}}, Mode: "append", Content: "sys-note"}
	if !applyPayloadSystemPromptsDoc(doc, "", "openai", "", http.Header{}, []string{"gpt-5.4"}, []config.PayloadSystemPromptRule{rule}, nil, nil) {
		t.Fatal("rule did not mutate payload")
	}
	if got := doc.Get("messages.0.role").String(); got != "system" {
		t.Fatalf("messages.0.role = %q, want system", got)
	}
	if got := doc.Get("messages.0.content").String(); got != "sys-note" {
		t.Fatalf("messages.0.content = %q, want sys-note", got)
	}
	if got := doc.Get("messages.1.role").String(); got != "user" {
		t.Fatalf("messages.1.role = %q, want user", got)
	}
}

func TestApplyPayloadSystemPromptDefaultDoesNotOverwriteExisting(t *testing.T) {
	doc := ojson.NewDocString(`{"instructions":"already-set"}`)
	rule := config.PayloadSystemPromptRule{Name: "default-rule", Models: []config.PayloadModelRule{{Name: "gpt-*"}}, Mode: "default", Content: "fallback"}
	if applyPayloadSystemPromptsDoc(doc, "", "responses", "", http.Header{}, []string{"gpt-5.4"}, []config.PayloadSystemPromptRule{rule}, nil, nil) {
		t.Fatal("default mode should not mutate existing instructions")
	}
	if got := doc.Get("instructions").String(); got != "already-set" {
		t.Fatalf("instructions = %q, want already-set", got)
	}
}

func TestApplyGeminiSnakeCaseAndNonTextPartsPreserved(t *testing.T) {
	doc := ojson.NewDocString(`{"system_instruction":{"parts":[{"text":"caller"},{"inlineData":{"mimeType":"image/png","data":"abc"}}]}}`)
	rule := config.PayloadSystemPromptRule{Name: "g-rule", Models: []config.PayloadModelRule{{Name: "gemini-*"}}, Mode: "prepend", Content: "prefix"}
	if !applyPayloadSystemPromptsDoc(doc, "", "gemini", "", http.Header{}, []string{"gemini-2.5-pro"}, []config.PayloadSystemPromptRule{rule}, nil, nil) {
		t.Fatal("rule did not mutate gemini snake_case payload")
	}
	if doc.Get("systemInstruction").Exists() {
		t.Fatalf("unexpected camelCase systemInstruction created: %s", doc.String())
	}
	if got := doc.Get("system_instruction.parts.#").Int(); got != 3 {
		t.Fatalf("parts count = %d, want 3 (%s)", got, doc.String())
	}
	if got := doc.Get("system_instruction.parts.0.text").String(); got != "prefix" {
		t.Fatalf("parts.0.text = %q, want prefix", got)
	}
	if got := doc.Get("system_instruction.parts.2.inlineData.mimeType").String(); got != "image/png" {
		t.Fatalf("non-text part lost: %s", doc.String())
	}
}

func TestApplyChatSystemPromptPreservesArrayContent(t *testing.T) {
	doc := ojson.NewDocString(`{"messages":[{"role":"system","content":[{"type":"text","text":"caller"},{"type":"image_url","image_url":{"url":"https://example.com/a.png"}}]},{"role":"user","content":"hi"}]}`)
	rule := config.PayloadSystemPromptRule{Name: "arr-rule", Models: []config.PayloadModelRule{{Name: "gpt-*"}}, Mode: "prepend", Content: "policy"}
	if !applyPayloadSystemPromptsDoc(doc, "", "openai", "", http.Header{}, []string{"gpt-5.4"}, []config.PayloadSystemPromptRule{rule}, nil, nil) {
		t.Fatal("rule did not mutate chat array content")
	}
	if !doc.Get("messages.0.content").IsArray() {
		t.Fatalf("content should remain array: %s", doc.String())
	}
	if got := doc.Get("messages.0.content.0.text").String(); got != "policy" {
		t.Fatalf("content.0.text = %q, want policy", got)
	}
	if got := doc.Get("messages.0.content.2.type").String(); got != "image_url" {
		t.Fatalf("non-text array part lost: %s", doc.String())
	}
}

func TestApplyMultiplePrependRulesPreserveDeclarationOrder(t *testing.T) {
	doc := ojson.NewDocString(`{"instructions":"caller"}`)
	rules := []config.PayloadSystemPromptRule{
		{Name: "first", Models: []config.PayloadModelRule{{Name: "gpt-*"}}, Mode: "prepend", Content: "A"},
		{Name: "second", Models: []config.PayloadModelRule{{Name: "gpt-*"}}, Mode: "prepend", Content: "B"},
	}
	if !applyPayloadSystemPromptsDoc(doc, "", "responses", "", http.Header{}, []string{"gpt-5.4"}, rules, nil, nil) {
		t.Fatal("rules did not mutate payload")
	}
	if got := doc.Get("instructions").String(); got != "A\n\nB\n\ncaller" {
		t.Fatalf("instructions = %q, want %q", got, "A\n\nB\n\ncaller")
	}
}

func TestApplyEmptyReplaceClearsAcrossProtocols(t *testing.T) {
	rule := config.PayloadSystemPromptRule{Name: "clear", Models: []config.PayloadModelRule{{Name: "*"}}, Mode: "replace", Content: ""}

	respDoc := ojson.NewDocString(`{"instructions":"old"}`)
	if !applyPayloadSystemPromptsDoc(respDoc, "", "responses", "", http.Header{}, []string{"m"}, []config.PayloadSystemPromptRule{rule}, nil, nil) || respDoc.Get("instructions").Exists() {
		t.Fatalf("responses instructions not cleared: %s", respDoc.String())
	}

	gemDoc := ojson.NewDocString(`{"systemInstruction":{"parts":[{"text":"old"}]}}`)
	if !applyPayloadSystemPromptsDoc(gemDoc, "", "gemini", "", http.Header{}, []string{"m"}, []config.PayloadSystemPromptRule{rule}, nil, nil) || gemDoc.Get("systemInstruction").Exists() {
		t.Fatalf("gemini systemInstruction not cleared: %s", gemDoc.String())
	}

	chatDoc := ojson.NewDocString(`{"messages":[{"role":"system","content":"old"},{"role":"user","content":"hi"}]}`)
	if !applyPayloadSystemPromptsDoc(chatDoc, "", "openai", "", http.Header{}, []string{"m"}, []config.PayloadSystemPromptRule{rule}, nil, nil) || chatDoc.Get("messages.#").Int() != 1 || chatDoc.Get("messages.0.role").String() != "user" {
		t.Fatalf("chat system message not cleared: %s", chatDoc.String())
	}

	claudeDoc := ojson.NewDocString(`{"system":[{"type":"text","text":"x-anthropic-billing-header: abc"},{"type":"text","text":"caller"}]}`)
	if !applyPayloadSystemPromptsDoc(claudeDoc, "", "claude", "", http.Header{}, []string{"m"}, []config.PayloadSystemPromptRule{rule}, nil, nil) || claudeDoc.Get("system.#").Int() != 1 {
		t.Fatalf("claude empty replace should keep only billing prefix: %s", claudeDoc.String())
	}
}
