package helps

import (
	"strconv"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
)

// capPayloadReasoningEffort edits only existing provider effort fields. It runs
// within the rule projection after filters so it cannot restore deleted fields.
func capPayloadReasoningEffort(doc payloadRuleDocument, protocol, root string, noteWrite func(string)) bool {
	mutated := false
	capField := func(relative string, replacement string) {
		path := buildPayloadPath(root, relative)
		value := doc.Get(path)
		var limited any
		switch {
		case replacement == "" && value.Type == ojson.Number && value.Int() > thinking.ThresholdHigh:
			limited = thinking.ThresholdHigh
		case replacement != "" && value.Type == ojson.String && thinking.AboveHigh(value.String()):
			limited = "high"
			if replacement == "HIGH" && value.String() == strings.ToUpper(value.String()) {
				limited = replacement
			}
		}
		if limited != nil && doc.Set(path, limited) == nil {
			noteWrite(path)
			mutated = true
		}
	}
	capItems := func(array, key, match, field string) {
		items := doc.Get(buildPayloadPath(root, array))
		if !items.IsArray() {
			return
		}
		items.ForEach(func(index, item ojson.Result) bool {
			if item.Get(key).String() == match {
				capField(array+"."+strconv.FormatInt(index.Int(), 10)+"."+field, "high")
			}
			return true
		})
	}
	capGemini := func(prefix string) {
		for _, name := range []string{"thinkingLevel", "thinking_level"} {
			capField(prefix+"."+name, "HIGH")
		}
		for _, name := range []string{"thinkingBudget", "thinking_budget"} {
			capField(prefix+"."+name, "")
		}
	}

	switch normalizePayloadFromProtocol(protocol) {
	case "codex", "responses", "xai":
		capField("reasoning.effort", "high")
		capItems("input", "type", "configuration_update", "reasoning.effort")
	case "openai":
		capField("reasoning_effort", "high")
		capGemini("extra_body.google.thinking_config")
	case "claude", "kiro":
		capField("output_config.effort", "high")
		capField("thinking.budget_tokens", "")
		capItems("messages", "role", "system", "output_config.effort")
	case "kimi", "kimi-ai", "kimi.ai", "kimi.com":
		capField("thinking.effort", "high")
		capField("reasoning_effort", "high")
	case "gemini", "antigravity":
		for _, generation := range []string{"generationConfig", "generation_config"} {
			capGemini(generation + ".thinkingConfig")
			capGemini(generation + ".thinking_config")
		}
	case "interactions":
		capGemini("generation_config")
		capGemini("generation_config.thinkingConfig")
		capGemini("generation_config.thinking_config")
	}
	return mutated
}
