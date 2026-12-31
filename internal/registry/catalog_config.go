package registry

import (
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
)

// ThinkingSupportOverride is a sparse override for ThinkingSupport. Nil fields
// inherit the live catalog value so partial thinking overrides preserve sibling
// thinking capabilities.
type ThinkingSupportOverride struct {
	Modes          *[]string `yaml:"modes,omitempty" json:"modes,omitempty"`
	Min            *int      `yaml:"min,omitempty" json:"min,omitempty"`
	Max            *int      `yaml:"max,omitempty" json:"max,omitempty"`
	ZeroAllowed    *bool     `yaml:"zero-allowed,omitempty" json:"zero-allowed,omitempty"`
	DynamicAllowed *bool     `yaml:"dynamic-allowed,omitempty" json:"dynamic-allowed,omitempty"`
	DisableType    *string   `yaml:"disable-type,omitempty" json:"disable-type,omitempty"`
	Levels         *[]string `yaml:"levels,omitempty" json:"levels,omitempty"`
}

// ModelOverride is a sparse per-model catalog override. Nil fields inherit the
// live catalog value, allowing individual keys to be removed without replacing
// the rest of a model definition.
type ModelOverride struct {
	DisplayName         *string                  `yaml:"display-name,omitempty" json:"display-name,omitempty"`
	Description         *string                  `yaml:"description,omitempty" json:"description,omitempty"`
	MaxContextLength    *int                     `yaml:"max-context-length,omitempty" json:"max-context-length,omitempty"`
	MaxCompletionTokens *int                     `yaml:"max-completion-tokens,omitempty" json:"max-completion-tokens,omitempty"`
	Thinking            *ThinkingSupportOverride `yaml:"thinking,omitempty" json:"thinking,omitempty"`
	InputModalities     *[]string                `yaml:"input-modalities,omitempty" json:"input-modalities,omitempty"`
	OutputModalities    *[]string                `yaml:"output-modalities,omitempty" json:"output-modalities,omitempty"`
	WebSearch           *bool                    `yaml:"web-search,omitempty" json:"web-search,omitempty"`
	CodexInstructions   *string                  `yaml:"codex-instructions,omitempty" json:"codex-instructions,omitempty"`
}

// CatalogSources overrides the source of each model catalog independently.
// Empty values retain the process default (embedded or official remote catalogs).
type CatalogSources struct {
	Catalog      string                   `yaml:"catalog" json:"catalog,omitempty"`
	CodexCatalog string                   `yaml:"codex-catalog" json:"codex-catalog,omitempty"`
	CodexPrompt  string                   `yaml:"codex-prompt" json:"codex-prompt,omitempty"`
	DevinCatalog string                   `yaml:"devin-catalog" json:"devin-catalog,omitempty"`
	Overrides    map[string]ModelOverride `yaml:"overrides,omitempty" json:"overrides,omitempty"`
}

// LookupModelOverride returns the matching sparse override for the first
// non-empty candidate ID (exact match first, then case-insensitive).
func (m CatalogSources) LookupModelOverride(candidates ...string) (ModelOverride, string, bool) {
	if len(m.Overrides) == 0 {
		return ModelOverride{}, "", false
	}
	for _, raw := range candidates {
		candidate := strings.TrimSpace(raw)
		if candidate == "" {
			continue
		}
		if override, ok := m.Overrides[candidate]; ok {
			return override, candidate, true
		}
		for configured, override := range m.Overrides {
			if strings.EqualFold(strings.TrimSpace(configured), candidate) {
				return override, configured, true
			}
		}
	}
	return ModelOverride{}, "", false
}

// ApplyModelOverrides clones model metadata and applies the matching sparse
// override. Matching checks the public ID first, then catalog and source IDs.
func (m CatalogSources) ApplyModelOverrides(models []*ModelInfo) []*ModelInfo {
	if len(models) == 0 || len(m.Overrides) == 0 {
		return models
	}
	out := make([]*ModelInfo, 0, len(models))
	for _, model := range models {
		if model == nil {
			continue
		}
		override, _, found := m.LookupModelOverride(model.ID, model.MetadataModelID, model.SourceModelID)
		if !found {
			out = append(out, model)
			continue
		}
		clone := cloneModelInfo(model)
		if override.DisplayName != nil {
			clone.DisplayName = *override.DisplayName
		}
		if override.Description != nil {
			clone.Description = *override.Description
		}
		if override.MaxContextLength != nil {
			clone.ContextLength, clone.MaxContextLength = *override.MaxContextLength, *override.MaxContextLength
		}
		if override.MaxCompletionTokens != nil {
			clone.MaxCompletionTokens, clone.OutputTokenLimit = *override.MaxCompletionTokens, *override.MaxCompletionTokens
		}
		if override.Thinking != nil {
			clone.Thinking = mergeThinkingSupport(clone.Thinking, override.Thinking)
			clone.ExplicitThinking = true
		}
		if override.InputModalities != nil {
			clone.SupportedInputModalities = append([]string(nil), (*override.InputModalities)...)
			clone.ExplicitInputModalities = true
		}
		if override.OutputModalities != nil {
			clone.SupportedOutputModalities = append([]string(nil), (*override.OutputModalities)...)
		}
		if override.WebSearch != nil {
			clone.SupportsWebSearch = *override.WebSearch
			if clone.NativeCapabilities == nil {
				clone.NativeCapabilities = &NativeCapabilities{}
			}
			value := *override.WebSearch
			clone.NativeCapabilities.WebSearch = &value
		}
		if override.CodexInstructions != nil {
			clone.CodexInstructions, clone.CodexInstructionsSource = *override.CodexInstructions, "override"
		}
		out = append(out, clone)
	}
	return out
}

func mergeThinkingSupport(base *ThinkingSupport, override *ThinkingSupportOverride) *ThinkingSupport {
	if override == nil {
		return base
	}
	var merged ThinkingSupport
	if base != nil {
		merged = *base
		merged.Modes = append([]string(nil), base.Modes...)
		merged.Levels = append([]string(nil), base.Levels...)
	}
	if override.Modes != nil {
		merged.Modes = append([]string(nil), (*override.Modes)...)
	}
	if override.Min != nil {
		merged.Min = *override.Min
	}
	if override.Max != nil {
		merged.Max = *override.Max
	}
	if override.ZeroAllowed != nil {
		merged.ZeroAllowed = *override.ZeroAllowed
	}
	if override.DynamicAllowed != nil {
		merged.DynamicAllowed = *override.DynamicAllowed
	}
	if override.DisableType != nil {
		merged.DisableType = *override.DisableType
	}
	if override.Levels != nil {
		merged.Levels = append([]string(nil), (*override.Levels)...)
	}
	return &merged
}

// Validate rejects relative paths and unsupported URL schemes.
func (m CatalogSources) Validate() error {
	for name, source := range map[string]string{"catalog": m.Catalog, "codex-catalog": m.CodexCatalog, "codex-prompt": m.CodexPrompt, "devin-catalog": m.DevinCatalog} {
		if source == "" || filepath.IsAbs(source) {
			continue
		}
		parsed, errParse := url.Parse(source)
		if errParse != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Hostname() == "" {
			return fmt.Errorf("models.%s must be an http(s) URL or an absolute local path", name)
		}
	}
	for id, override := range m.Overrides {
		if strings.TrimSpace(id) == "" {
			return fmt.Errorf("models.overrides contains an empty model id")
		}
		if override.MaxContextLength != nil && *override.MaxContextLength < 0 {
			return fmt.Errorf("models.overrides.%s.max-context-length must be non-negative", id)
		}
		if override.MaxCompletionTokens != nil && *override.MaxCompletionTokens < 0 {
			return fmt.Errorf("models.overrides.%s.max-completion-tokens must be non-negative", id)
		}
	}
	return nil
}
