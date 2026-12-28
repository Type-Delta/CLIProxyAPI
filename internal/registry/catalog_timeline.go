package registry

import "slices"

// StaticCatalogModel is the user-visible metadata for a model on one static
// catalog provider. Providers can publish different limits for the same ID.
type StaticCatalogModel struct {
	ID, Provider, Vendor            string
	ContextLength, MaxOutputTokens  int
	ThinkingLevels, InputModalities []string
}

// StaticCatalogSnapshot reports static definitions and whether this process
// has loaded the configured source, or is running with remote updates off.
func StaticCatalogSnapshot() ([]StaticCatalogModel, bool) {
	updater := generalCatalogUpdater
	updater.mu.Lock()
	defer updater.mu.Unlock()
	ready := updater.source == "disabled" || updater.publishedSeq != 0
	data := getModels()
	if data == nil {
		return nil, false
	}
	sections := []struct {
		provider string
		models   []*ModelInfo
	}{
		{"claude", data.Claude}, {"gemini", data.Gemini}, {"gemini-interactions", data.Gemini},
		{"vertex", data.Vertex}, {"aistudio", data.AIStudio}, {"google-ultra", data.GoogleUltra},
		{"codex", WithCodexBuiltins(data.CodexPro)}, {"codex", data.CodexPlus},
		{"codex", data.CodexTeam}, {"codex", data.CodexFree}, {"copilot", data.Copilot},
		{"kimi", data.Kimi}, {"antigravity", data.Antigravity}, {"xai", WithXAIBuiltins(data.XAI)},
		{"meta", data.Meta}, {"devin", data.Devin},
	}

	seen := make(map[[2]string]bool)
	var result []StaticCatalogModel
	for _, section := range sections {
		for _, info := range section.models {
			key := [2]string{section.provider, info.ID}
			if seen[key] {
				continue
			}
			seen[key] = true
			entry := StaticCatalogModel{
				ID: info.ID, Provider: section.provider, Vendor: info.OwnedBy,
				ContextLength: info.ContextLength, MaxOutputTokens: info.MaxCompletionTokens,
				InputModalities: slices.Clone(info.SupportedInputModalities),
			}
			if entry.ContextLength == 0 {
				entry.ContextLength = info.InputTokenLimit
			}
			if entry.MaxOutputTokens == 0 {
				entry.MaxOutputTokens = info.OutputTokenLimit
			}
			if info.Thinking != nil {
				entry.ThinkingLevels = slices.Clone(info.Thinking.Levels)
			}
			result = append(result, entry)
		}
	}
	return result, ready
}

// RegisteredModelIDs returns model IDs known to the live registry, including
// routes temporarily unavailable due to credential state.
func (r *ModelRegistry) RegisteredModelIDs() []string {
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	ids := make([]string, 0, len(r.models))
	for id := range r.models {
		ids = append(ids, id)
	}
	return ids
}
