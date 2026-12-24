package helps

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/antigravitycatalog"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

// AntigravityRequestModel holds the selected upstream model and the explicit
// thinking level used for the selection on this attempt.
type AntigravityRequestModel struct {
	cliproxyauth.AntigravityModelSelection
	Level          thinking.ThinkingLevel
	RequestedLevel string
	group          *registry.ModelInfo
	Err            error
}

// SelectAntigravityRequestModel reads caller intent before translation or static
// thinking validation can insert defaults or clamp an explicit level.
func SelectAntigravityRequestModel(ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth, model, baseModel, from string, source []byte, opts cliproxyexecutor.Options, countTokens bool) AntigravityRequestModel {
	if from == "" {
		from = "antigravity"
	}
	level := thinking.RequestedAntigravityThinkingLevel(source, from, model)
	requestedLevel := string(level)
	info := AntigravityGroupedModel(auth, baseModel, opts)
	if level == "" {
		requestedLevel = antigravityWireEffort(PayloadRequestedModel(opts, model))
	}
	// Upstream selection still resolves deprecated reroutes and credential
	// capabilities for count-token requests without an explicit level.
	selection := cliproxyauth.SelectAntigravityModel(ctx, auth, baseModel, string(level), cfg)
	result := AntigravityRequestModel{AntigravityModelSelection: selection, Level: level, RequestedLevel: requestedLevel}
	if info == nil {
		return result
	}
	group := info.AntigravityThinking
	levelName := string(level)
	if levelName == "" || (level == thinking.LevelNone && group.WireModels[levelName] == "") {
		if strings.EqualFold(baseModel, group.BaseID) {
			levelName = group.DefaultLevel
		} else {
			levelName = strings.TrimPrefix(strings.ToLower(baseModel), strings.ToLower(group.BaseID)+"-")
		}
	}
	wire := group.WireModels[levelName]
	if wire == "" {
		if thinking.HasLevel(group.KnownLevels, levelName) {
			result.Err = antigravityThinkingUnavailable(model, levelName)
		}
		return result
	}
	result.group = info
	result.Level = thinking.ThinkingLevel(levelName)
	// Prefer the catalog match for a published combined wire ID, including
	// its output cap and explicit search capability.
	if !strings.EqualFold(wire, group.BaseID) && levelName != string(level) {
		selection = cliproxyauth.SelectAntigravityModel(ctx, auth, wire, levelName, cfg)
	}
	if selection.MaxOutputTokens > 0 && strings.EqualFold(selection.ID, wire) {
		result.AntigravityModelSelection = selection
		return result
	}
	result.AntigravityModelSelection = cliproxyauth.SelectAntigravityModel(ctx, auth, wire, "", cfg)
	return result
}

func antigravityWireEffort(id string) string {
	if suffix := strings.LastIndexByte(id, '-'); suffix >= 0 {
		if level := strings.ToLower(id[suffix+1:]); thinking.AboveHigh(level) {
			return level
		}
	}
	return ""
}

// UsageModel is the model and effort recorded for usage. A grouped family
// reports its base ID with the selected level, so effort variants and their
// combined wire IDs share one analytics model.
func (model AntigravityRequestModel) UsageModel() (string, string) {
	if model.group == nil {
		return model.ID, ""
	}
	return model.group.AntigravityThinking.BaseID, string(model.Level)
}

// AntigravityGroupedModel looks up the catalog published for the selected
// credential, including routes exposed under a prefix or alias.
func AntigravityGroupedModel(auth *cliproxyauth.Auth, model string, opts cliproxyexecutor.Options) *registry.ModelInfo {
	if auth == nil {
		return nil
	}
	requested, _ := opts.Metadata[cliproxyexecutor.RequestedModelMetadataKey].(string)
	reg := registry.GetGlobalRegistry()
	for _, id := range []string{model, thinking.ParseSuffix(requested).ModelName, auth.Prefix + "/" + model} {
		info := reg.ClientModelInfo(auth.ID, id)
		if info == nil || info.AntigravityThinking == nil {
			continue
		}
		group := info.AntigravityThinking
		modelID := strings.ToLower(model)
		baseID := strings.ToLower(group.BaseID)
		level, legacyVariant := strings.CutPrefix(modelID, baseID+"-")
		if modelID == baseID || (legacyVariant && group.WireModels[level] != "") {
			info.ID = modelID
			return info
		}
	}
	return nil
}

func antigravityThinkingUnavailable(model, level string) error {
	return &cliproxyauth.Error{
		Code:       cliproxyauth.ErrorCodeAntigravityTargetUnavailable,
		Message:    fmt.Sprintf("Antigravity model %s does not offer thinking level %s on this credential", model, level),
		HTTPStatus: http.StatusServiceUnavailable,
	}
}

// TranslationModelInfo uses the selected snapshot's explicit search capability
// when changing models or when the credential snapshot carries an explicit
// web search override. A missing capability on a changed model is not a hint to
// consult the registry.
func (model AntigravityRequestModel) TranslationModelInfo(req cliproxyexecutor.Request, baseModel string, from sdktranslator.Format) *registry.ModelInfo {
	if model.group != nil && model.MaxOutputTokens == 0 {
		return model.group
	}
	if model.ID == baseModel && model.MaxOutputTokens == 0 {
		if info, ok := cliproxyauth.ResolvedModelInfo(req); ok && info != nil {
			homeVeto := info.NativeCapabilities != nil && info.NativeCapabilities.WebSearch != nil && !*info.NativeCapabilities.WebSearch
			if model.WebSearchExplicit {
				ws := model.WebSearch && !homeVeto
				if from != sdktranslator.FormatClaude {
					cloned := *info
					if cloned.NativeCapabilities != nil {
						caps := *cloned.NativeCapabilities
						caps.WebSearch = &ws
						cloned.NativeCapabilities = &caps
					} else {
						cloned.NativeCapabilities = &registry.NativeCapabilities{WebSearch: &ws}
					}
					cloned.SupportsWebSearch = ws
					return &cloned
				}
				return &registry.ModelInfo{ID: model.ID, SupportsWebSearch: ws, NativeCapabilities: &registry.NativeCapabilities{WebSearch: &ws}}
			}
			if homeVeto {
				if from == sdktranslator.FormatClaude {
					ws := false
					return &registry.ModelInfo{ID: model.ID, SupportsWebSearch: false, NativeCapabilities: &registry.NativeCapabilities{WebSearch: &ws}}
				}
				return info
			}
			if from != sdktranslator.FormatClaude {
				return info
			}
			// Keep the legacy Claude capability lookup when neither snapshot nor request vetoes web search.
			return nil
		}
		if model.WebSearchExplicit {
			ws := model.WebSearch
			return &registry.ModelInfo{ID: model.ID, SupportsWebSearch: ws, NativeCapabilities: &registry.NativeCapabilities{WebSearch: &ws}}
		}
		return nil
	}
	ws := model.WebSearch
	if info, ok := cliproxyauth.ResolvedModelInfo(req); ok && info != nil && info.NativeCapabilities != nil && info.NativeCapabilities.WebSearch != nil && !*info.NativeCapabilities.WebSearch {
		ws = false
	}
	return &registry.ModelInfo{ID: model.ID, SupportsWebSearch: ws, NativeCapabilities: &registry.NativeCapabilities{WebSearch: &ws}}
}

const minClaudeThinkingBudget int64 = 1024

// CapAntigravityMaxOutputTokensDoc preserves a smaller caller limit and keeps
// Claude thinking budgets below the effective output limit.
func CapAntigravityMaxOutputTokensDoc(doc *ojson.Doc, limit int, isClaudeModel bool) {
	if doc == nil || limit <= 0 {
		return
	}
	effectiveMaxOutputTokens := int64(limit)
	for _, path := range []string{
		"request.generationConfig.maxOutputTokens",
		"request.generationConfig.max_output_tokens",
		"request.generation_config.maxOutputTokens",
		"request.generation_config.max_output_tokens",
	} {
		value := doc.Get(path)
		if value.Exists() && value.Type == ojson.Number && value.Int() > 0 && value.Int() < effectiveMaxOutputTokens {
			effectiveMaxOutputTokens = value.Int()
		}
	}
	CanonicalizeAntigravityGenerationConfigDoc(doc)
	_ = doc.Delete("request.generationConfig.max_output_tokens")
	_ = doc.Set("request.generationConfig.maxOutputTokens", effectiveMaxOutputTokens)
	if !isClaudeModel {
		return
	}
	for _, budgetPath := range []string{
		"request.generationConfig.thinkingConfig.thinkingBudget",
		"request.generationConfig.thinkingConfig.thinking_budget",
		"request.generationConfig.thinking_config.thinkingBudget",
		"request.generationConfig.thinking_config.thinking_budget",
	} {
		budget := doc.Get(budgetPath)
		if !budget.Exists() || budget.Type != ojson.Number {
			continue
		}
		budgetVal := budget.Int()
		if budgetVal < 0 {
			continue
		}
		if budgetVal >= effectiveMaxOutputTokens {
			budgetVal = effectiveMaxOutputTokens - 1
		}
		if budgetVal < minClaudeThinkingBudget {
			_ = doc.Delete("request.generationConfig.thinkingConfig")
			_ = doc.Delete("request.generationConfig.thinking_config")
			return
		}
		if budgetVal != budget.Int() {
			_ = doc.Set(budgetPath, budgetVal)
		}
	}
}

// CanonicalizeAntigravityGenerationConfigDoc merges snake_case generation_config
// into camelCase generationConfig and removes generation_config so outbound
// payloads never emit duplicate proto-JSON containers.
func CanonicalizeAntigravityGenerationConfigDoc(doc *ojson.Doc) {
	if doc == nil {
		return
	}
	snakeGen := doc.Get("request.generation_config")
	if !snakeGen.Exists() {
		return
	}
	if snakeGen.IsObject() {
		MergeAntigravityProtoObjectDoc(doc, "request.generationConfig", snakeGen, "maxoutputtokens")
	}
	_ = doc.Delete("request.generation_config")
}

// MergeAntigravityProtoObjectDoc merges non-conflicting fields from src into the
// JSON object at dstPath, matching keys by proto-JSON canonical form (case- and
// underscore-insensitive) so existing destination fields take precedence without
// introducing duplicate proto-JSON aliases.
func MergeAntigravityProtoObjectDoc(doc *ojson.Doc, dstPath string, src ojson.Result, skipNormalizedKeys ...string) {
	if doc == nil || !src.IsObject() {
		return
	}
	dst := doc.Get(dstPath)
	if !dst.IsObject() {
		if len(skipNormalizedKeys) == 0 {
			_ = doc.SetRaw(dstPath, src.Raw)
			return
		}
		if dst.Exists() {
			_ = doc.Delete(dstPath)
		}
	}
	existing := make(map[string]struct{}, len(skipNormalizedKeys))
	for _, skip := range skipNormalizedKeys {
		existing[normalizeAntigravityProtoKey(skip)] = struct{}{}
	}
	if dst.IsObject() {
		dst.ForEach(func(key, _ ojson.Result) bool {
			existing[normalizeAntigravityProtoKey(key.String())] = struct{}{}
			return true
		})
	}
	src.ForEach(func(key, value ojson.Result) bool {
		k := key.String()
		norm := normalizeAntigravityProtoKey(k)
		if _, exists := existing[norm]; exists {
			return true
		}
		_ = doc.SetRaw(dstPath+"."+escapeAntigravityOJSONKey(k), value.Raw)
		existing[norm] = struct{}{}
		return true
	})
}

func normalizeAntigravityProtoKey(key string) string {
	var b strings.Builder
	b.Grow(len(key))
	for i := 0; i < len(key); i++ {
		c := key[i]
		if c == '_' {
			continue
		}
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		b.WriteByte(c)
	}
	return b.String()
}

func escapeAntigravityOJSONKey(key string) string {
	var b strings.Builder
	b.Grow(len(key))
	for i := 0; i < len(key); i++ {
		c := key[i]
		if (i == 0 && (c == ':' || c == '[' || c == '{' || c == '!')) ||
			c == '.' || c == '\\' || c == '|' || c == '#' || c == '*' || c == '?' || c == '@' {
			b.WriteByte('\\')
		}
		b.WriteByte(c)
	}
	return b.String()
}

// ApplyAntigravityRequestThinkingDoc formats a selected level with the canonical
// provider applier while leaving unmatched requests on the original path.
func ApplyAntigravityRequestThinkingDoc(doc *ojson.Doc, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, model AntigravityRequestModel) error {
	return ApplyAntigravityRequestThinkingDocContext(context.Background(), doc, req, opts, model)
}

// ApplyAntigravityRequestThinkingDocContext formats a selected level with the
// canonical provider applier while tagging thinking logs with the request ID from ctx.
func ApplyAntigravityRequestThinkingDocContext(ctx context.Context, doc *ojson.Doc, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, model AntigravityRequestModel) error {
	from := opts.SourceFormat.String()
	if model.Err != nil {
		return model.Err
	}
	if model.group != nil && model.MaxOutputTokens == 0 {
		if errApply := applyPublishedAntigravityThinkingDoc(doc, req, opts, model.group); errApply != nil {
			return errApply
		}
		const path = "request.generationConfig.thinkingConfig"
		group := model.group.AntigravityThinking
		if model.Level != "" && (doc.Get(path+".thinkingLevel").Exists() ||
			(strings.EqualFold(model.ID, group.BaseID) && !strings.EqualFold(group.BaseID, req.Model))) &&
			!doc.Get(path+".thinkingBudget").Exists() {
			_ = doc.Set(path+".thinkingLevel", strings.ToUpper(string(model.Level)))
		}
		return nil
	}
	level := strings.TrimSpace(string(model.Level))
	effectiveLevel := ""
	switch {
	case model.MaxOutputTokens > 0 && level != "":
		effectiveLevel = level
	case model.BareGeminiResolved && level != "":
		if _, variant, ok := antigravitycatalog.BareGeminiFamilyID(model.ID); ok && variant != "" {
			if variant != "tiered" {
				// Validate against this credential's resolved variant level rather than
				// the shared global registry entry (covers ungrouped/persisted catalogs,
				// multi-account level skew, and fallback to a different variant).
				effectiveLevel = variant
			} else if modelLevel := antigravitycatalog.NormalizeThinkingLevelString(model.ModelThinkingLevel); modelLevel != "" {
				effectiveLevel = modelLevel
			} else if staticInfo := antigravityStaticModelInfoByID(model.ID); staticInfo != nil && staticInfo.Thinking != nil && len(staticInfo.Thinking.Levels) > 0 {
				// Validate tiered variants against their static declared thinking levels
				// (e.g. gemini-3.8-flash-tiered supports low/medium/high) so unsupported
				// levels are rejected rather than bypassing capability validation.
				if from == "" {
					from = "antigravity"
				}
				originalSource := opts.OriginalRequest
				if len(originalSource) == 0 {
					originalSource = req.Payload
				}
				targetModel := model.ID
				if parsed := thinking.ParseSuffix(req.Model); parsed.HasSuffix && parsed.RawSuffix != "" {
					targetModel = model.ID + "(" + parsed.RawSuffix + ")"
				}
				summary := translatedRequestSummaryConfigDoc(sdktranslator.Default(), doc, req.Payload, originalSource, req.Model, from, "antigravity")
				errApply := thinking.ApplyThinkingWithModelInfoAndSummaryDocContext(ctx, doc, req.Payload, targetModel, from, "antigravity", "antigravity", staticInfo, summary)
				if errApply == nil {
					_ = util.DeleteJSONDocIfExists(doc, "request.generationConfig.thinking_config")
				}
				return errApply
			} else if normLevel := antigravitycatalog.NormalizeThinkingLevelString(level); normLevel != "" {
				effectiveLevel = normLevel
			}
		}
	}
	if effectiveLevel == "" {
		return ApplyRequestThinkingDocContext(ctx, doc, req, opts, from, "antigravity", "antigravity")
	}
	if from == "" {
		from = "antigravity"
	}
	modelInfo := &registry.ModelInfo{ID: model.ID, Thinking: &registry.ThinkingSupport{Levels: []string{effectiveLevel}}}
	originalSource := opts.OriginalRequest
	if len(originalSource) == 0 {
		originalSource = req.Payload
	}
	summary := translatedRequestSummaryConfigDoc(sdktranslator.Default(), doc, req.Payload, originalSource, req.Model, from, "antigravity")
	errApply := thinking.ApplyThinkingWithModelInfoAndSummaryDocContext(ctx, doc, req.Payload, model.ID+"("+effectiveLevel+")", from, "antigravity", "antigravity", modelInfo, summary)
	if errApply == nil {
		_ = util.DeleteJSONDocIfExists(doc, "request.generationConfig.thinking_config")
	}
	return errApply
}

func applyPublishedAntigravityThinkingDoc(doc *ojson.Doc, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, info *registry.ModelInfo) error {
	from := opts.SourceFormat.String()
	if info == nil {
		return ApplyRequestThinkingDoc(doc, req, opts, from, "antigravity", "antigravity")
	}
	original := opts.OriginalRequest
	if len(original) == 0 {
		original = req.Payload
	}
	level := thinking.RequestedAntigravityThinkingLevel(req.Payload, from, req.Model)
	group := info.AntigravityThinking
	if level != "" && level != thinking.LevelNone && thinking.HasLevel(group.KnownLevels, string(level)) && group.WireModels[string(level)] == "" {
		return antigravityThinkingUnavailable(req.Model, string(level))
	}
	summary := translatedRequestSummaryConfigDoc(sdktranslator.Default(), doc, req.Payload, original, req.Model, from, "antigravity")
	if errApply := thinking.ApplyThinkingWithModelInfoAndSummaryDoc(doc, req.Payload, req.Model, from, "antigravity", "antigravity", info, summary); errApply != nil {
		return errApply
	}
	_ = util.DeleteJSONDocIfExists(doc, "request.generationConfig.thinking_config")
	if level == thinking.LevelNone && group.WireModels[string(level)] != "" {
		const path = "request.generationConfig.thinkingConfig"
		_ = doc.Delete(path + ".thinkingBudget")
		_ = doc.Set(path+".thinkingLevel", "NONE")
	}
	return nil
}

func antigravityStaticModelInfoByID(modelID string) *registry.ModelInfo {
	norm := strings.ToLower(strings.TrimSpace(modelID))
	if norm == "" {
		return nil
	}
	for _, info := range registry.GetAntigravityModels() {
		if info != nil && strings.EqualFold(strings.TrimSpace(info.ID), norm) {
			return info
		}
	}
	return nil
}
