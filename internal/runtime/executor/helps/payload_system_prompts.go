package helps

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

func applyPayloadSystemPromptsDoc(doc payloadRuleDocument, root, protocol, fromProtocol string, headers http.Header, candidates []string, rules []config.PayloadSystemPromptRule, noteWrite func(string), markTouched func(string)) bool {
	if doc == nil || len(rules) == 0 || len(candidates) == 0 {
		return false
	}
	type matchedRule struct {
		mode    string
		content string
	}
	matched := make([]matchedRule, 0, len(rules))
	for _, rule := range rules {
		if !rule.IsEnabled() || !payloadModelRulesMatchDoc(rule.Models, protocol, fromProtocol, headers, doc, root, candidates) {
			continue
		}
		mode := strings.ToLower(strings.TrimSpace(rule.Mode))
		if mode == "" {
			mode = "default"
		}
		if strings.TrimSpace(rule.Content) == "" && mode != "replace" {
			continue
		}
		matched = append(matched, matchedRule{mode: mode, content: rule.Content})
	}
	if len(matched) == 0 {
		return false
	}

	// Preserve declaration order for contiguous prepend rules (A then B yields A, B, caller)
	// by applying each contiguous prepend run in reverse order.
	ordered := make([]matchedRule, 0, len(matched))
	for i := 0; i < len(matched); {
		if matched[i].mode != "prepend" {
			ordered = append(ordered, matched[i])
			i++
			continue
		}
		j := i + 1
		for j < len(matched) && matched[j].mode == "prepend" {
			j++
		}
		for k := j - 1; k >= i; k-- {
			ordered = append(ordered, matched[k])
		}
		i = j
	}

	changed := false
	for _, rule := range ordered {
		if targetPath, ok := applyPayloadSystemPromptRule(doc, root, protocol, rule.mode, rule.content); ok {
			changed = true
			if noteWrite != nil && targetPath != "" {
				noteWrite(targetPath)
			}
			if markTouched != nil && targetPath != "" {
				markTouched(targetPath)
			}
		}
	}
	return changed
}

func applyPayloadSystemPromptRule(doc payloadRuleDocument, root, protocol, mode, content string) (string, bool) {
	proto := strings.ToLower(strings.TrimSpace(protocol))
	switch proto {
	case "claude", "anthropic", "messages":
		path := buildPayloadPath(root, "system")
		return path, applyClaudeSystemPrompt(doc, path, mode, content)
	case "codex", "responses", "xai", "meta":
		path := buildPayloadPath(root, "instructions")
		return path, applyInstructionsPrompt(doc, path, mode, content)
	case "gemini", "gemini-cli", "vertex", "antigravity":
		path := resolveGeminiSystemInstructionPath(doc, root)
		return path, applyGeminiSystemPrompt(doc, path, mode, content)
	default:
		path := buildPayloadPath(root, "messages")
		return path, applyChatSystemPrompt(doc, path, mode, content)
	}
}

func resolveGeminiSystemInstructionPath(doc payloadRuleDocument, root string) string {
	camel := buildPayloadPath(root, "systemInstruction")
	snake := buildPayloadPath(root, "system_instruction")
	if doc.Get(snake).Exists() && !doc.Get(camel).Exists() {
		return snake
	}
	return camel
}

func applyInstructionsPrompt(doc payloadRuleDocument, path, mode, content string) bool {
	existing := doc.Get(path)
	old := strings.TrimSpace(existing.String())
	if mode == "replace" && strings.TrimSpace(content) == "" {
		if !existing.Exists() {
			return false
		}
		return doc.Delete(path) == nil
	}
	if mode == "default" && old != "" {
		return false
	}
	value := content
	switch mode {
	case "prepend":
		if old != "" {
			value = content + "\n\n" + old
		}
	case "append":
		if old != "" {
			value = old + "\n\n" + content
		}
	case "replace":
	default:
		if old != "" {
			return false
		}
	}
	if old == value && existing.Exists() {
		return false
	}
	return doc.Set(path, value) == nil
}

func applyGeminiSystemPrompt(doc payloadRuleDocument, path, mode, content string) bool {
	partsPath := path + ".parts"
	parts := doc.Get(partsPath)
	var existing []ojson.Result
	if parts.Exists() && parts.IsArray() {
		existing = parts.Array()
	}

	if mode == "default" && len(existing) > 0 {
		return false
	}

	if mode == "replace" && strings.TrimSpace(content) == "" {
		nonText := geminiNonTextParts(existing)
		if len(nonText) == 0 {
			if !doc.Get(path).Exists() {
				return false
			}
			return doc.Delete(path) == nil
		}
		raw, err := json.Marshal(nonText)
		if err != nil {
			return false
		}
		return doc.SetRaw(partsPath, string(raw)) == nil
	}

	newPartBytes, errMarshal := json.Marshal(map[string]string{"text": content})
	if errMarshal != nil {
		return false
	}
	newPart := json.RawMessage(newPartBytes)

	result := make([]json.RawMessage, 0, len(existing)+1)
	switch mode {
	case "prepend":
		result = append(result, newPart)
		for _, item := range existing {
			result = append(result, json.RawMessage(item.Raw))
		}
	case "append":
		for _, item := range existing {
			result = append(result, json.RawMessage(item.Raw))
		}
		result = append(result, newPart)
	case "replace":
		result = append(result, newPart)
		result = append(result, geminiNonTextParts(existing)...)
	case "default":
		result = append(result, newPart)
	default:
		return false
	}

	raw, err := json.Marshal(result)
	if err != nil {
		return false
	}
	return doc.SetRaw(partsPath, string(raw)) == nil
}

func geminiNonTextParts(items []ojson.Result) []json.RawMessage {
	out := make([]json.RawMessage, 0)
	for _, item := range items {
		if item.Get("text").Exists() && item.Get("text").Type == ojson.String {
			// Skip pure text parts; keep parts that carry non-text fields (e.g., functionCall, inlineData, thoughtSignature).
			hasOtherField := false
			item.ForEach(func(k, _ ojson.Result) bool {
				if k.String() != "text" {
					hasOtherField = true
					return false
				}
				return true
			})
			if !hasOtherField {
				continue
			}
		}
		out = append(out, json.RawMessage(item.Raw))
	}
	return out
}

func applyClaudeSystemPrompt(doc payloadRuleDocument, path, mode, content string) bool {
	current := doc.Get(path)
	if mode == "replace" && strings.TrimSpace(content) == "" {
		if !current.Exists() {
			return false
		}
		if current.IsArray() {
			blocks := current.Array()
			prefix := 0
			for prefix < len(blocks) && isClaudePrefixBlock(blocks[prefix]) {
				prefix++
			}
			if prefix > 0 {
				kept := make([]json.RawMessage, 0, prefix)
				for i := 0; i < prefix; i++ {
					kept = append(kept, json.RawMessage(blocks[i].Raw))
				}
				raw, err := json.Marshal(kept)
				if err != nil {
					return false
				}
				return doc.SetRaw(path, string(raw)) == nil
			}
		}
		return doc.Delete(path) == nil
	}
	if !current.Exists() {
		return doc.Set(path, content) == nil
	}
	if current.Type == ojson.String {
		old := current.String()
		if mode == "default" && strings.TrimSpace(old) != "" {
			return false
		}
		value := content
		switch mode {
		case "prepend":
			if old != "" {
				value = content + "\n\n" + old
			}
		case "append":
			if old != "" {
				value = old + "\n\n" + content
			}
		case "replace":
		case "default":
		}
		return doc.Set(path, value) == nil
	}
	if !current.IsArray() {
		return doc.Set(path, content) == nil
	}
	blocks := current.Array()
	prefix := 0
	for prefix < len(blocks) && isClaudePrefixBlock(blocks[prefix]) {
		prefix++
	}
	if mode == "default" && len(blocks) > prefix {
		return false
	}
	encodedNew, errMarshal := json.Marshal(map[string]string{"type": "text", "text": content})
	if errMarshal != nil {
		return false
	}
	newBlock := json.RawMessage(encodedNew)
	result := make([]json.RawMessage, 0, len(blocks)+1)
	// Always preserve cloaked billing and Claude Code identity prefix blocks verbatim
	// (including cache_control and any extra fields).
	for i := 0; i < prefix; i++ {
		result = append(result, json.RawMessage(blocks[i].Raw))
	}
	switch mode {
	case "prepend":
		result = append(result, newBlock)
		for i := prefix; i < len(blocks); i++ {
			result = append(result, json.RawMessage(blocks[i].Raw))
		}
	case "append":
		for i := prefix; i < len(blocks); i++ {
			result = append(result, json.RawMessage(blocks[i].Raw))
		}
		result = append(result, newBlock)
	case "replace":
		if content != "" {
			result = append(result, newBlock)
		}
	case "default":
		if len(blocks) == prefix {
			result = append(result, newBlock)
		}
	default:
		return false
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return false
	}
	return doc.SetRaw(path, string(raw)) == nil
}

func isClaudePrefixBlock(block ojson.Result) bool {
	text := strings.ToLower(strings.TrimSpace(block.Get("text").String()))
	if strings.Contains(text, "you are claude code") {
		return true
	}
	if strings.Contains(text, "x-anthropic-billing-header") || strings.Contains(text, "anthropic-billing") {
		return true
	}
	return false
}

func applyChatSystemPrompt(doc payloadRuleDocument, path, mode, content string) bool {
	messages := doc.Get(path)
	if !messages.Exists() || !messages.IsArray() {
		return false
	}
	items := messages.Array()
	systemIdx := -1
	for i, item := range items {
		role := strings.ToLower(strings.TrimSpace(item.Get("role").String()))
		if role == "system" || role == "developer" {
			systemIdx = i
			break
		}
	}
	if mode == "replace" && strings.TrimSpace(content) == "" {
		if systemIdx < 0 {
			return false
		}
		filtered := make([]json.RawMessage, 0, len(items)-1)
		for i, item := range items {
			if i == systemIdx {
				continue
			}
			filtered = append(filtered, json.RawMessage(item.Raw))
		}
		raw, err := json.Marshal(filtered)
		if err != nil {
			return false
		}
		return doc.SetRaw(path, string(raw)) == nil
	}
	if mode == "default" && systemIdx >= 0 {
		return false
	}
	if systemIdx >= 0 {
		contentPath := path + "." + strconv.Itoa(systemIdx) + ".content"
		contentNode := items[systemIdx].Get("content")
		if contentNode.IsArray() {
			return applyChatSystemPromptArray(doc, contentPath, contentNode.Array(), mode, content)
		}
		old := contentNode.String()
		value := content
		switch mode {
		case "prepend":
			if old != "" {
				value = content + "\n\n" + old
			}
		case "append":
			if old != "" {
				value = old + "\n\n" + content
			}
		case "replace":
		default:
			return false
		}
		return doc.Set(contentPath, value) == nil
	}
	encoded, err := json.Marshal(map[string]string{"role": "system", "content": content})
	if err != nil {
		return false
	}
	// When no system message exists, always insert at index 0 before user/assistant turns.
	all := make([]json.RawMessage, 0, len(items)+1)
	all = append(all, json.RawMessage(encoded))
	all = append(all, rawMessages(items)...)
	raw, err := json.Marshal(all)
	if err != nil {
		return false
	}
	return doc.SetRaw(path, string(raw)) == nil
}

func applyChatSystemPromptArray(doc payloadRuleDocument, contentPath string, parts []ojson.Result, mode, content string) bool {
	encodedPart, errMarshal := json.Marshal(map[string]string{"type": "text", "text": content})
	if errMarshal != nil {
		return false
	}
	newPart := json.RawMessage(encodedPart)
	result := make([]json.RawMessage, 0, len(parts)+1)
	switch mode {
	case "prepend":
		result = append(result, newPart)
		for _, part := range parts {
			result = append(result, json.RawMessage(part.Raw))
		}
	case "append":
		for _, part := range parts {
			result = append(result, json.RawMessage(part.Raw))
		}
		result = append(result, newPart)
	case "replace":
		result = append(result, newPart)
		for _, part := range parts {
			if strings.EqualFold(strings.TrimSpace(part.Get("type").String()), "text") {
				continue
			}
			result = append(result, json.RawMessage(part.Raw))
		}
	default:
		return false
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return false
	}
	return doc.SetRaw(contentPath, string(raw)) == nil
}

func rawMessages(items []ojson.Result) []json.RawMessage {
	out := make([]json.RawMessage, 0, len(items))
	for _, item := range items {
		out = append(out, json.RawMessage(item.Raw))
	}
	return out
}
