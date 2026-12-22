package helps

import (
	"strconv"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
)

// capPayloadReasoningEffort edits only existing Codex and Claude effort fields.
// It runs within the rule projection after filters so it cannot restore deleted fields.
func capPayloadReasoningEffort(doc payloadRuleDocument, protocol, root string, noteWrite func(string)) bool {
	mutated := false
	capField := func(relative, ceiling, uppercase string, budget int) {
		path := buildPayloadPath(root, relative)
		value := doc.Get(path)
		var limited any
		switch {
		case value.Type == ojson.Number && budget > 0 && value.Int() > int64(budget):
			limited = budget
		case value.Type == ojson.String && thinking.ExceedsLevel(value.String(), ceiling):
			limited = ceiling
			if uppercase != "" && value.String() == strings.ToUpper(value.String()) {
				limited = uppercase
			}
		}
		if limited != nil && doc.Set(path, limited) == nil {
			noteWrite(path)
			mutated = true
		}
	}
	capItems := func(array, key, match, field, ceiling string) {
		items := doc.Get(buildPayloadPath(root, array))
		if !items.IsArray() {
			return
		}
		items.ForEach(func(index, item ojson.Result) bool {
			if item.Get(key).String() == match {
				capField(array+"."+strconv.FormatInt(index.Int(), 10)+"."+field, ceiling, "", 0)
			}
			return true
		})
	}
	switch normalizePayloadFromProtocol(protocol) {
	case "codex":
		capField("reasoning.effort", "xhigh", "XHIGH", thinking.ThresholdXHigh)
		capItems("input", "type", "configuration_update", "reasoning.effort", "xhigh")
	case "claude":
		capField("output_config.effort", "high", "HIGH", thinking.ThresholdHigh)
		capField("thinking.budget_tokens", "high", "", thinking.ThresholdHigh)
		capItems("messages", "role", "system", "output_config.effort", "high")
	}
	return mutated
}
