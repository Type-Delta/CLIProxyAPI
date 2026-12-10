package registry

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// modelDisplayNameWordRefinements fixes casing for common model-family words.
var modelDisplayNameWordRefinements = map[string]string{
	"ai":         "AI",
	"api":        "API",
	"asr":        "ASR",
	"cpa":        "CPA",
	"cpauk":      "CPAUK",
	"deepseek":   "DeepSeek",
	"glm":        "GLM",
	"gpt":        "GPT",
	"llm":        "LLM",
	"mai":        "MAI",
	"mcp":        "MCP",
	"minimax":    "MiniMax",
	"ocr":        "OCR",
	"openai":     "OpenAI",
	"openrouter": "OpenRouter",
	"swe":        "SWE",
	"tts":        "TTS",
	"xai":        "xAI",
}

// GenerateModelDisplayName derives a human-readable label from a model ID.
// Hyphens, underscores, slashes, and whitespace become word boundaries. The
// first rune of each word is uppercased, then common product words receive
// their canonical casing.
func GenerateModelDisplayName(modelID string) string {
	modelID = strings.TrimSpace(modelID)
	if modelID == "" {
		return ""
	}

	words := strings.FieldsFunc(modelID, func(r rune) bool {
		return r == '-' || r == '_' || r == '/' || unicode.IsSpace(r)
	})
	if len(words) == 0 {
		return modelID
	}

	for i, word := range words {
		if refined, ok := modelDisplayNameWordRefinements[strings.ToLower(word)]; ok {
			words[i] = refined
			continue
		}
		words[i] = capitalizeModelDisplayNameWord(word)
	}
	return strings.Join(words, " ")
}

func capitalizeModelDisplayNameWord(word string) string {
	first, size := utf8.DecodeRuneInString(word)
	if first == utf8.RuneError && size == 0 {
		return word
	}
	return string(unicode.ToUpper(first)) + word[size:]
}
