package management

import (
	"cmp"
	"fmt"
	"net/http"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/MoeForge/moego/regexp"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/constant"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/modelconfig"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v8/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

type inventoryModel struct {
	UpstreamID     string `json:"upstream_id"`
	PublicID       string `json:"public_id"`
	RouteKind      string `json:"route_kind"`
	Active         bool   `json:"active"`
	InactiveReason string `json:"inactive_reason"`
	MatchedRule    string `json:"matched_rule,omitempty"`
	ForceMapping   bool   `json:"force_mapping"`
	DisplayName    string `json:"display_name,omitempty"`
	QuotaExceeded  bool   `json:"quota_exceeded,omitempty"`
}

type inventoryCredential struct {
	ID              string                   `json:"id"`
	AuthIndex       string                   `json:"auth_index"`
	Name            string                   `json:"name,omitempty"`
	DisplayName     string                   `json:"display_name,omitempty"`
	Label           string                   `json:"label,omitempty"`
	Provider        string                   `json:"provider"`
	Channel         string                   `json:"channel"`
	AuthKind        string                   `json:"auth_kind"`
	Disabled        bool                     `json:"disabled"`
	Status          string                   `json:"status,omitempty"`
	StatusMessage   string                   `json:"status_message,omitempty"`
	Prefix          string                   `json:"prefix,omitempty"`
	Priority        int                      `json:"priority,omitempty"`
	Weight          int                      `json:"weight,omitempty"`
	ExclusionPolicy string                   `json:"exclusion_policy"`
	ExcludedRules   []string                 `json:"excluded_rules"`
	CustomAliases   []config.OAuthModelAlias `json:"custom_aliases"`
	Models          []inventoryModel         `json:"models"`
}

type inventoryCatalogModel struct {
	ID              string             `json:"id"`
	MetadataModelID string             `json:"metadata_model_id,omitempty"`
	Status          string             `json:"status"`
	BackingCount    int                `json:"backing_count"`
	TotalCount      int                `json:"total_count"`
	ExcludedCount   int                `json:"excluded_count"`
	Providers       []string           `json:"providers"`
	Defaults        *inventoryMetadata `json:"defaults,omitempty"`
	// MetadataSources lists what each channel reports for this model before overrides.
	// Channels can disagree; Defaults then holds only one of the answers.
	MetadataSources       []inventoryMetadataSource `json:"metadata_sources"`
	Override              *registry.ModelOverride   `json:"override"`
	Effective             *inventoryMetadata        `json:"effective,omitempty"`
	EditedFields          []string                  `json:"edited_fields"`
	MatchingSystemPrompts []string                  `json:"matching_system_prompts"`
	MatchingPayloadRules  []string                  `json:"matching_payload_rules"`
	MatchingRoutingRules  []string                  `json:"matching_routing_rules"`
}

// inventoryMetadataSource is one distinct answer of a channel, shared by the
// credentials that report it.
type inventoryMetadataSource struct {
	Channel       string             `json:"channel"`
	UpstreamID    string             `json:"upstream_id"`
	CredentialIDs []string           `json:"credential_ids"`
	Metadata      *inventoryMetadata `json:"metadata"`
	// Inherited is what the channel uses unless it has an override of its own.
	Inherited *inventoryMetadata `json:"inherited"`
}

type inventoryMetadata struct {
	DisplayName             string                    `json:"display_name,omitempty"`
	Description             string                    `json:"description,omitempty"`
	MaxContextLength        int                       `json:"max_context_length,omitempty"`
	MaxCompletionTokens     int                       `json:"max_completion_tokens,omitempty"`
	Thinking                *registry.ThinkingSupport `json:"thinking,omitempty"`
	InputModalities         []string                  `json:"input_modalities,omitempty"`
	OutputModalities        []string                  `json:"output_modalities,omitempty"`
	WebSearch               bool                      `json:"web_search,omitempty"`
	CodexInstructions       string                    `json:"codex_instructions,omitempty"`
	CodexInstructionsSource string                    `json:"codex_instructions_source,omitempty"`
}

type catalogModelAccumulator struct {
	entry         *inventoryCatalogModel
	backingCreds  map[string]struct{}
	excludedCreds map[string]struct{}
	totalCreds    map[string]struct{}
	hasDirect     bool
	hasAlias      bool
	candidateInfo *registry.ModelInfo
	activeInfo    *registry.ModelInfo
	activeSources metadataSourceSet
	idleSources   metadataSourceSet
}

type metadataSourceSet []inventoryMetadataSource

// add records a credential's answer, merging it with an identical one of its channel.
// Codex instructions stay out: they belong to the model and would repeat long prompts.
func (s *metadataSourceSet) add(cfg *config.Config, cred inventoryCredential, upstreamID string, route, reported *registry.ModelInfo) {
	metadata := inventoryMetadataForModel(reported)
	if metadata == nil {
		return
	}
	// The registered route already has overrides, so they are applied anew to what was reported,
	// under the IDs of the route.
	info := *reported
	info.ID, info.UnprefixedID, info.MetadataModelID, info.SourceModelID = route.ID, route.UnprefixedID, route.MetadataModelID, route.SourceModelID
	inheritedInfo := *cfg.Models.ApplyModelOverrides([]*registry.ModelInfo{&info})[0]
	if setting := config.ResolveOAuthModelSetting(cfg.OAuthSettings[cred.Channel], cmp.Or(route.UnprefixedID, route.ID), route.MetadataModelID, route.Name, route.SourceModelID); setting != nil && setting.MaxContextLength > 0 && cred.AuthKind != "apikey" {
		inheritedInfo.ContextLength, inheritedInfo.MaxContextLength = setting.MaxContextLength, setting.MaxContextLength
	}
	inherited := inventoryMetadataForModel(&inheritedInfo)
	for _, item := range []*inventoryMetadata{metadata, inherited} {
		item.CodexInstructions, item.CodexInstructionsSource = "", ""
	}
	for i := range *s {
		known := &(*s)[i]
		if known.Channel == cred.Channel && known.UpstreamID == upstreamID && reflect.DeepEqual(known.Metadata, metadata) && reflect.DeepEqual(known.Inherited, inherited) {
			known.CredentialIDs = append(known.CredentialIDs, cred.ID)
			return
		}
	}
	*s = append(*s, inventoryMetadataSource{
		Channel:       cred.Channel,
		UpstreamID:    upstreamID,
		CredentialIDs: []string{cred.ID},
		Metadata:      metadata,
		Inherited:     inherited,
	})
}

func inventoryMetadataForModel(model *registry.ModelInfo) *inventoryMetadata {
	if model == nil {
		return nil
	}
	webSearch := model.SupportsWebSearch
	if model.NativeCapabilities != nil && model.NativeCapabilities.WebSearch != nil {
		webSearch = *model.NativeCapabilities.WebSearch
	}
	maxContext := model.MaxContextLength
	if maxContext == 0 {
		maxContext = model.ContextLength
	}
	maxCompletion := model.MaxCompletionTokens
	if maxCompletion == 0 {
		maxCompletion = model.OutputTokenLimit
	}
	var thinkingCopy *registry.ThinkingSupport
	if model.Thinking != nil {
		copyVal := *model.Thinking
		copyVal.Modes = append([]string(nil), model.Thinking.Modes...)
		copyVal.Levels = append([]string(nil), model.Thinking.Levels...)
		thinkingCopy = &copyVal
	}
	return &inventoryMetadata{
		DisplayName:             model.DisplayName,
		Description:             model.Description,
		MaxContextLength:        maxContext,
		MaxCompletionTokens:     maxCompletion,
		Thinking:                thinkingCopy,
		InputModalities:         append([]string(nil), model.SupportedInputModalities...),
		OutputModalities:        append([]string(nil), model.SupportedOutputModalities...),
		WebSearch:               webSearch,
		CodexInstructions:       model.CodexInstructions,
		CodexInstructionsSource: model.CodexInstructionsSource,
	}
}

// GetModelsInventory returns the live catalog and credential projection used by
// the unified Models Management page. It intentionally contains no secrets.
func (h *Handler) GetModelsInventory(c *gin.Context) {
	h.mu.Lock()
	var cfgSnapshot *config.Config
	if h.cfg != nil {
		cfgSnapshot = h.cfg.CloneForRuntime()
	}
	h.mu.Unlock()
	if cfgSnapshot == nil {
		cfgSnapshot = &config.Config{}
	}

	reg := registry.GetGlobalRegistry()
	snapshots := reg.GetClientInventorySnapshots()
	snapshotByID := make(map[string]registry.ClientInventorySnapshot, len(snapshots))
	for _, snap := range snapshots {
		snapshotByID[snap.ID] = snap
	}

	authByID := make(map[string]*coreauth.Auth)
	var orderedAuthIDs []string
	seenAuthID := make(map[string]struct{})
	if h.authManager != nil {
		for _, auth := range h.authManager.List() {
			if auth == nil || strings.TrimSpace(auth.ID) == "" {
				continue
			}
			authByID[auth.ID] = auth
			if _, exists := seenAuthID[auth.ID]; !exists {
				seenAuthID[auth.ID] = struct{}{}
				orderedAuthIDs = append(orderedAuthIDs, auth.ID)
			}
		}
	}
	for _, snap := range snapshots {
		if _, exists := seenAuthID[snap.ID]; !exists {
			seenAuthID[snap.ID] = struct{}{}
			orderedAuthIDs = append(orderedAuthIDs, snap.ID)
		}
	}
	sort.Strings(orderedAuthIDs)

	accumulators := make(map[string]*catalogModelAccumulator)
	ensureAccumulator := func(id, metadataID string) *catalogModelAccumulator {
		acc := accumulators[id]
		if acc == nil {
			acc = &catalogModelAccumulator{
				entry: &inventoryCatalogModel{
					ID:                    id,
					MetadataModelID:       metadataID,
					Status:                "unadvertised",
					Providers:             []string{},
					EditedFields:          []string{},
					MatchingSystemPrompts: []string{},
					MatchingPayloadRules:  []string{},
					MatchingRoutingRules:  []string{},
				},
				backingCreds:  make(map[string]struct{}),
				excludedCreds: make(map[string]struct{}),
				totalCreds:    make(map[string]struct{}),
			}
			accumulators[id] = acc
		} else if acc.entry.MetadataModelID == "" && metadataID != "" {
			acc.entry.MetadataModelID = metadataID
		}
		return acc
	}

	channels := make(map[string]bool)
	for channel := range cfgSnapshot.OAuthExcludedModels {
		channels[channel] = true
	}
	for channel := range cfgSnapshot.OAuthModelAlias {
		channels[channel] = true
	}
	for channel := range cfgSnapshot.OAuthSettings {
		channels[channel] = true
	}

	nowUTC := time.Now().UTC()
	credentials := make([]inventoryCredential, 0, len(orderedAuthIDs))
	for _, credID := range orderedAuthIDs {
		auth := authByID[credID]
		snap, hasSnap := snapshotByID[credID]

		provider := strings.ToLower(strings.TrimSpace(snap.Provider))
		if auth != nil && strings.TrimSpace(auth.Provider) != "" {
			provider = strings.ToLower(strings.TrimSpace(auth.Provider))
		}
		authKind := "oauth"
		if auth != nil {
			if kind := strings.ToLower(strings.TrimSpace(string(auth.AuthKind()))); kind != "" {
				authKind = kind
			}
		}

		channel := coreauth.CredentialChannel(provider, authKind)
		if authKind != "apikey" && channel != "" {
			channels[channel] = true
		}

		exclusionPolicy, excludedRules := resolveCredentialExclusions(cfgSnapshot, auth, provider, channel, authKind)
		customAliases := []config.OAuthModelAlias{}
		if auth != nil && auth.Attributes != nil {
			if aliases := coreauth.OAuthModelAliasesForAuth(auth.Attributes, nil); len(aliases) > 0 {
				customAliases = aliases
			}
		}
		effectiveAliases := customAliases
		if len(effectiveAliases) == 0 && authKind != "apikey" && channel != "" {
			effectiveAliases = cfgSnapshot.OAuthModelAlias[channel]
		}

		cred := inventoryCredential{
			ID:              credID,
			Provider:        provider,
			Channel:         channel,
			AuthKind:        authKind,
			ExclusionPolicy: exclusionPolicy,
			ExcludedRules:   excludedRules,
			CustomAliases:   customAliases,
			Models:          []inventoryModel{},
		}
		if auth != nil {
			auth.EnsureIndex()
			cred.AuthIndex = auth.Index
			cred.Name = strings.TrimSpace(auth.FileName)
			if cred.Name == "" {
				cred.Name = auth.ID
			}
			cred.DisplayName = credentialDisplayName(auth)
			cred.Label = auth.Label
			cred.Disabled = auth.Disabled
			cred.Prefix = strings.TrimSpace(auth.Prefix)
			_, status, statusMsg, _ := reconcileAuthFileCooldownState(auth, nowUTC)
			cred.Status = string(status)
			cred.StatusMessage = statusMsg
			fields := sdkAuth.ReadCredentialFields(auth)
			if fields.Priority != nil {
				cred.Priority = *fields.Priority
			}
			if fields.Weight != nil {
				cred.Weight = int(*fields.Weight)
			}
		} else {
			cred.Name = credID
			cred.DisplayName = credID
		}

		if hasSnap {
			cred.Models = buildCredentialInventoryModels(cred, snap, auth, effectiveAliases, cfgSnapshot, nowUTC, accumulators, ensureAccumulator)
		}

		credentials = append(credentials, cred)
	}

	// Ensure any model configured in models.overrides is visible even if no
	// credential currently advertises it.
	for id, override := range cfgSnapshot.Models.Overrides {
		acc := ensureAccumulator(id, "")
		if len(acc.entry.EditedFields) == 0 {
			acc.entry.EditedFields = overrideFields(override)
		}
	}

	officialPrompts := registry.GetCodexModelPrompts()
	bundledPrompts := registry.GetBundledCodexModelPrompts()
	genericCodexInstructions, _ := registry.GetCodexClientGenericInstructions()

	ids := make([]string, 0, len(accumulators))
	for id := range accumulators {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	catalogModels := make([]*inventoryCatalogModel, 0, len(ids))
	for _, id := range ids {
		acc := accumulators[id]
		entry := acc.entry
		entry.TotalCount = len(acc.totalCreds)
		entry.BackingCount = len(acc.backingCreds)
		entry.ExcludedCount = len(acc.excludedCreds)
		sort.Strings(entry.Providers)
		// Credentials that do not serve the model only matter when none does.
		entry.MetadataSources = acc.activeSources
		if len(entry.MetadataSources) == 0 {
			entry.MetadataSources = acc.idleSources
		}
		if entry.MetadataSources == nil {
			entry.MetadataSources = []inventoryMetadataSource{}
		}

		switch {
		case entry.BackingCount == 0:
			entry.Status = "unadvertised"
		case !acc.hasDirect && acc.hasAlias:
			entry.Status = "alias"
		case len(entry.Providers) > 1:
			entry.Status = "multi_provider"
		default:
			entry.Status = "advertised"
		}

		// Resolve true pre-override catalog defaults first.
		defaultInfo := resolveCatalogDefaultModelInfo(id, entry.MetadataModelID, acc.candidateInfo, acc.activeInfo)
		entry.Defaults = inventoryMetadataForModel(defaultInfo)
		codexKey := codexPromptLookupKey(id, entry.MetadataModelID)
		defaultCodexPrompt, defaultCodexSource := resolveDefaultCodexInstructions(codexKey, officialPrompts, bundledPrompts, genericCodexInstructions)
		if defaultCodexPrompt != "" {
			if entry.Defaults == nil {
				entry.Defaults = &inventoryMetadata{}
			}
			entry.Defaults.CodexInstructions = defaultCodexPrompt
			entry.Defaults.CodexInstructionsSource = defaultCodexSource
		}

		route := registry.ModelInfo{ID: id, MetadataModelID: entry.MetadataModelID}
		if acc.activeInfo != nil {
			route.UnprefixedID = acc.activeInfo.UnprefixedID
		} else if acc.candidateInfo != nil {
			route.UnprefixedID = acc.candidateInfo.UnprefixedID
		}
		override, _, hasOverride := cfgSnapshot.Models.LookupModelOverride(id, route.UnprefixedID, entry.MetadataModelID)
		if hasOverride {
			copyOverride := override
			entry.Override = &copyOverride
			entry.EditedFields = overrideFields(override)
		}

		// Compute effective metadata by applying configured overrides onto defaultInfo
		// (or synthesizing a base info if only overrides exist).
		var effectiveBase *registry.ModelInfo
		if defaultInfo != nil || hasOverride {
			base := route
			if defaultInfo != nil {
				// The defaults can come from the upstream model, but the override is for this name.
				base = *defaultInfo
				base.ID, base.UnprefixedID, base.MetadataModelID = route.ID, route.UnprefixedID, route.MetadataModelID
			}
			effectiveBase = cfgSnapshot.Models.ApplyModelOverrides([]*registry.ModelInfo{&base})[0]
		}
		if len(override.Channels) > 0 {
			if public := reg.GetModelInfo(id, ""); public != nil {
				effectiveBase = public
			}
		}
		if effectiveBase != nil {
			entry.Effective = inventoryMetadataForModel(effectiveBase)
		} else if entry.Defaults != nil {
			copyMeta := *entry.Defaults
			entry.Effective = &copyMeta
		}
		if entry.Effective != nil && strings.TrimSpace(entry.Effective.CodexInstructions) == "" && defaultCodexPrompt != "" {
			entry.Effective.CodexInstructions = defaultCodexPrompt
			entry.Effective.CodexInstructionsSource = defaultCodexSource
		}

		matchCandidates := uniqueNonEmptyStrings(id, entry.MetadataModelID)
		entry.MatchingSystemPrompts = matchingSystemPromptNames(cfgSnapshot.Payload.SystemPrompts, matchCandidates)
		entry.MatchingPayloadRules = matchingPayloadRuleLabels(cfgSnapshot.Payload, matchCandidates)
		entry.MatchingRoutingRules = matchingRoutingRuleLabels(cfgSnapshot.Routing.Rules, matchCandidates)

		catalogModels = append(catalogModels, entry)
	}

	catalogs := gin.H{
		"catalog":       catalogSourceSnapshot(cfgSnapshot.Models.Catalog),
		"codex_catalog": catalogSourceSnapshot(cfgSnapshot.Models.CodexCatalog),
		"codex_prompt":  catalogSourceSnapshot(cfgSnapshot.Models.CodexPrompt),
		"devin_catalog": catalogSourceSnapshot(cfgSnapshot.Models.DevinCatalog),
	}

	channelDefaults := gin.H{}
	for channel := range channels {
		excluded := cfgSnapshot.OAuthExcludedModels[channel]
		if excluded == nil {
			excluded = []string{}
		}
		aliases := cfgSnapshot.OAuthModelAlias[channel]
		if aliases == nil {
			aliases = []config.OAuthModelAlias{}
		}
		settings := cfgSnapshot.OAuthSettings[channel]
		if settings == nil {
			settings = []config.OAuthModelSetting{}
		}
		channelDefaults[channel] = gin.H{
			"excluded_models": excluded,
			"model_aliases":   aliases,
			"settings":        settings,
		}
	}

	systemPrompts := cfgSnapshot.Payload.SystemPrompts
	if systemPrompts == nil {
		systemPrompts = []config.PayloadSystemPromptRule{}
	}

	c.JSON(http.StatusOK, gin.H{
		"observed_at":      nowUTC.Format(time.RFC3339),
		"catalogs":         catalogs,
		"channel_defaults": channelDefaults,
		"credentials":      credentials,
		"catalog_models":   catalogModels,
		"system_prompts":   systemPrompts,
	})
}

func resolveCredentialExclusions(cfg *config.Config, auth *coreauth.Auth, provider, channel, authKind string) (string, []string) {
	if authKind == "apikey" {
		if auth != nil && cfg != nil {
			if rules := apiKeyConfigExcludedModels(cfg, auth, provider); len(rules) > 0 {
				return "provider_config", append([]string(nil), rules...)
			}
		}
		if auth != nil && auth.Attributes != nil {
			if raw := strings.TrimSpace(auth.Attributes["excluded_models"]); raw != "" {
				return "custom_override", splitTrimNonEmpty(raw)
			}
		}
		return "provider_config", []string{}
	}
	if auth != nil && auth.Attributes != nil {
		if raw := strings.TrimSpace(auth.Attributes["excluded_models"]); raw != "" {
			return "custom_override", splitTrimNonEmpty(raw)
		}
	}
	if cfg != nil {
		if rules := cfg.OAuthExcludedModels[provider]; len(rules) > 0 {
			return "inherits_channel", append([]string(nil), rules...)
		}
		if channel != "" && channel != provider {
			if rules := cfg.OAuthExcludedModels[channel]; len(rules) > 0 {
				return "inherits_channel", append([]string(nil), rules...)
			}
		}
	}
	return "inherits_channel", []string{}
}

func apiKeyConfigExcludedModels(cfg *config.Config, auth *coreauth.Auth, provider string) []string {
	switch provider {
	case constant.Gemini:
		if entry := coreauth.ResolveCatalogAPIKeyConfig(cfg.GeminiKey, auth); entry != nil {
			return entry.ExcludedModels
		}
	case constant.GeminiInteractions:
		if entry := coreauth.ResolveCatalogAPIKeyConfig(cfg.InteractionsKey, auth); entry != nil {
			return entry.ExcludedModels
		}
	case "claude":
		if entry := coreauth.ResolveCatalogAPIKeyConfig(cfg.ClaudeKey, auth); entry != nil {
			return entry.ExcludedModels
		}
	case "vertex":
		if entry := coreauth.ResolveCatalogAPIKeyConfig(cfg.VertexCompatAPIKey, auth); entry != nil {
			return entry.ExcludedModels
		}
	case "codex":
		if entry := coreauth.ResolveCatalogAPIKeyConfig(cfg.CodexKey, auth); entry != nil {
			return entry.ExcludedModels
		}
	case "xai":
		if entry := coreauth.ResolveCatalogAPIKeyConfig(cfg.XAIKey, auth); entry != nil {
			return entry.ExcludedModels
		}
	case "meta":
		if entry := coreauth.ResolveCatalogAPIKeyConfig(cfg.MetaKey, auth); entry != nil {
			return entry.ExcludedModels
		}
	}
	return nil
}

func buildCredentialInventoryModels(
	cred inventoryCredential,
	snap registry.ClientInventorySnapshot,
	auth *coreauth.Auth,
	aliases []config.OAuthModelAlias,
	cfg *config.Config,
	nowUTC time.Time,
	accumulators map[string]*catalogModelAccumulator,
	ensureAccumulator func(id, metadataID string) *catalogModelAccumulator,
) []inventoryModel {
	activePublicIDs := make(map[string]struct{}, len(snap.Models))
	activeBySource := make(map[string]string, len(snap.Models))
	activeByPrefixedSource := make(map[string]string, len(snap.Models))

	for _, m := range snap.Models {
		if m == nil || strings.TrimSpace(m.ID) == "" {
			continue
		}
		activePublicIDs[m.ID] = struct{}{}
	}

	aliasForceMapping := make(map[string]bool, len(aliases))
	for _, a := range aliases {
		key := strings.ToLower(strings.TrimSpace(a.Name)) + "->" + strings.ToLower(strings.TrimSpace(a.Alias))
		if a.ForceMapping {
			aliasForceMapping[key] = true
		}
	}

	// Candidates predate overrides and aliases, so they hold what the channel itself reports.
	candidateByID := make(map[string]*registry.ModelInfo, len(snap.Candidates))
	for _, cand := range snap.Candidates {
		if cand != nil {
			candidateByID[strings.ToLower(strings.TrimSpace(cand.ID))] = cand
		}
	}

	out := make([]inventoryModel, 0, len(snap.Models)+len(snap.Candidates))
	prefix := strings.TrimSpace(cred.Prefix)

	for _, m := range snap.Models {
		if m == nil || strings.TrimSpace(m.ID) == "" {
			continue
		}
		upstreamID, kind := classifyActiveRoute(m, cred.Provider, prefix, activePublicIDs)
		forceMap := aliasForceMapping[strings.ToLower(upstreamID)+"->"+strings.ToLower(m.ID)]
		if !forceMap && m.OAuthAlias != "" {
			forceMap = aliasForceMapping[strings.ToLower(upstreamID)+"->"+strings.ToLower(m.OAuthAlias)]
		}
		quotaExceeded := isAuthModelInCooldown(auth, m.ID, nowUTC)

		out = append(out, inventoryModel{
			UpstreamID:    upstreamID,
			PublicID:      m.ID,
			RouteKind:     kind,
			Active:        true,
			ForceMapping:  forceMap,
			DisplayName:   m.DisplayName,
			QuotaExceeded: quotaExceeded,
		})

		if kind == "alias" || kind == "fork" {
			activeBySource[strings.ToLower(upstreamID)] = m.ID
		}
		if kind == "prefix" {
			activeByPrefixedSource[strings.ToLower(upstreamID)] = m.ID
		}

		acc := ensureAccumulator(m.ID, m.MetadataModelID)
		acc.totalCreds[cred.ID] = struct{}{}
		acc.backingCreds[cred.ID] = struct{}{}
		reported := candidateByID[strings.ToLower(upstreamID)]
		if reported == nil {
			reported = candidateByID[strings.ToLower(m.ID)]
		}
		if reported == nil {
			reported = m
		}
		acc.activeSources.add(cfg, cred, upstreamID, m, reported)
		if kind == "alias" || kind == "fork" {
			acc.hasAlias = true
		} else {
			acc.hasDirect = true
		}
		if acc.activeInfo == nil {
			acc.activeInfo = m
		}
		if cred.Provider != "" && !containsString(acc.entry.Providers, cred.Provider) {
			acc.entry.Providers = append(acc.entry.Providers, cred.Provider)
		}
	}

	for _, cand := range snap.Candidates {
		if cand == nil || strings.TrimSpace(cand.ID) == "" {
			continue
		}
		if acc := accumulators[cand.ID]; acc != nil && acc.candidateInfo == nil {
			acc.candidateInfo = cand
		}
		if _, isActiveDirect := activePublicIDs[cand.ID]; isActiveDirect {
			continue
		}
		if cfg.ForceModelPrefix && prefix != "" {
			if _, hasPrefixed := activePublicIDs[prefix+"/"+cand.ID]; hasPrefixed {
				continue
			}
			if _, hasPrefixed := activeByPrefixedSource[strings.ToLower(cand.ID)]; hasPrefixed {
				continue
			}
		}

		reason := ""
		matchedRule := ""
		if matched, ok := matchExcludedRule(cred.ExcludedRules, cand.ID, cand.SourceModelID); ok {
			matchedRule = matched
			if cred.ExclusionPolicy == "inherits_channel" {
				reason = "channel_excluded"
			} else {
				reason = "credential_excluded"
			}
		} else if aliasTarget, replaced := activeBySource[strings.ToLower(cand.ID)]; replaced {
			reason = "replaced_by_alias"
			matchedRule = aliasTarget
		} else if cred.Disabled {
			reason = "credential_disabled"
		} else {
			reason = "filtered"
		}

		out = append(out, inventoryModel{
			UpstreamID:     cand.ID,
			PublicID:       cand.ID,
			RouteKind:      "direct",
			Active:         false,
			InactiveReason: reason,
			MatchedRule:    matchedRule,
			DisplayName:    cand.DisplayName,
		})

		acc := ensureAccumulator(cand.ID, cand.MetadataModelID)
		if acc.candidateInfo == nil {
			acc.candidateInfo = cand
		}
		acc.totalCreds[cred.ID] = struct{}{}
		acc.idleSources.add(cfg, cred, cand.ID, cand, cand)
		if reason != "replaced_by_alias" {
			acc.excludedCreds[cred.ID] = struct{}{}
		}
		if cred.Provider != "" && !containsString(acc.entry.Providers, cred.Provider) {
			acc.entry.Providers = append(acc.entry.Providers, cred.Provider)
		}
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].PublicID != out[j].PublicID {
			return out[i].PublicID < out[j].PublicID
		}
		return out[i].UpstreamID < out[j].UpstreamID
	})
	return out
}

func classifyActiveRoute(m *registry.ModelInfo, provider, prefix string, activePublicIDs map[string]struct{}) (string, string) {
	if m.OAuthAlias != "" {
		source := strings.TrimSpace(m.OAuthAliasSource)
		if source == "" {
			source = strings.TrimSpace(m.MetadataModelID)
		}
		if source == "" {
			source = m.ID
		}
		_, sourceActive := activePublicIDs[source]
		if !sourceActive && prefix != "" {
			_, sourceActive = activePublicIDs[prefix+"/"+source]
		}
		if sourceActive {
			return source, "fork"
		}
		return source, "alias"
	}

	if prefix != "" && strings.HasPrefix(m.ID, prefix+"/") {
		base := strings.TrimPrefix(m.ID, prefix+"/")
		if base != "" {
			return base, "prefix"
		}
	}

	if m.SourceModelID != "" && !strings.EqualFold(m.SourceModelID, m.ID) {
		return m.SourceModelID, "alias"
	}
	if m.SourceModelID == "" && m.MetadataModelID != "" && !strings.EqualFold(m.MetadataModelID, m.ID) && provider != "copilot" && provider != "devin" {
		return m.MetadataModelID, "alias"
	}
	if m.SourceModelID != "" {
		return m.SourceModelID, "direct"
	}
	return m.ID, "direct"
}

func isAuthModelInCooldown(auth *coreauth.Auth, modelID string, nowUTC time.Time) bool {
	if auth == nil || len(auth.ModelStates) == 0 {
		return false
	}
	state := auth.ModelStates[modelID]
	if state == nil {
		return false
	}
	if state.Quota.Exceeded && (state.Quota.NextRecoverAt.IsZero() || state.Quota.NextRecoverAt.After(nowUTC)) {
		return true
	}
	if state.Unavailable && !state.NextRetryAfter.IsZero() && state.NextRetryAfter.After(nowUTC) {
		return true
	}
	return false
}

func resolveCatalogDefaultModelInfo(id, metadataID string, candidateInfo, activeInfo *registry.ModelInfo) *registry.ModelInfo {
	candidates := uniqueNonEmptyStrings(metadataID, id)
	if idx := strings.Index(id, "/"); idx != -1 {
		base := strings.TrimSpace(id[idx+1:])
		if base != "" {
			candidates = append(candidates, base)
		}
	}
	for _, lookupID := range candidates {
		if staticInfo := registry.LookupStaticModelInfo(lookupID); staticInfo != nil {
			return staticInfo
		}
	}
	if candidateInfo != nil {
		return candidateInfo
	}
	return activeInfo
}

func codexPromptLookupKey(id, metadataID string) string {
	if strings.TrimSpace(metadataID) != "" {
		return strings.TrimSpace(metadataID)
	}
	if idx := strings.Index(id, "/"); idx != -1 {
		if base := strings.TrimSpace(id[idx+1:]); base != "" {
			return base
		}
	}
	return strings.TrimSpace(id)
}

func resolveDefaultCodexInstructions(key string, official, bundled registry.CodexModelPrompts, generic string) (string, string) {
	if key == "" {
		return "", ""
	}
	if prompt := official.Lookup(key); strings.TrimSpace(prompt.Base) != "" || strings.TrimSpace(prompt.Template) != "" {
		if strings.TrimSpace(prompt.Base) != "" {
			return prompt.Base, "official"
		}
		return prompt.Template, "official"
	}
	if prompt := bundled.Lookup(key); strings.TrimSpace(prompt.Base) != "" || strings.TrimSpace(prompt.Template) != "" {
		if strings.TrimSpace(prompt.Base) != "" {
			return prompt.Base, "bundled"
		}
		return prompt.Template, "bundled"
	}
	if strings.HasPrefix(strings.ToLower(key), "gpt-") && strings.TrimSpace(generic) != "" {
		return generic, "generic"
	}
	return "", ""
}

func matchExcludedRule(rules []string, modelID, sourceID string) (string, bool) {
	normModel := strings.ToLower(strings.TrimSpace(modelID))
	normSource := strings.ToLower(strings.TrimSpace(sourceID))
	for _, rule := range rules {
		pattern := strings.ToLower(strings.TrimSpace(rule))
		if pattern == "" {
			continue
		}
		if modelconfig.MatchExcludedModelPattern(pattern, normModel) || (normSource != "" && normSource != normModel && modelconfig.MatchExcludedModelPattern(pattern, normSource)) {
			return rule, true
		}
	}
	return "", false
}

func matchesAnyPayloadModelRule(rules []config.PayloadModelRule, modelIDs []string) bool {
	for _, rule := range rules {
		pattern := strings.ToLower(strings.TrimSpace(rule.Name))
		if pattern == "" {
			continue
		}
		for _, id := range modelIDs {
			if modelconfig.MatchExcludedModelPattern(pattern, strings.ToLower(strings.TrimSpace(id))) {
				return true
			}
		}
	}
	return false
}

func matchingSystemPromptNames(rules []config.PayloadSystemPromptRule, modelIDs []string) []string {
	out := []string{}
	for i, rule := range rules {
		if !rule.IsEnabled() || !matchesAnyPayloadModelRule(rule.Models, modelIDs) {
			continue
		}
		label := strings.TrimSpace(rule.ID)
		if label == "" {
			label = strings.TrimSpace(rule.Name)
		}
		if label == "" {
			label = fmt.Sprintf("system-prompt-%d", i)
		}
		out = append(out, label)
	}
	return out
}

func matchingPayloadRuleLabels(payload config.PayloadConfig, modelIDs []string) []string {
	out := []string{}
	for i, rule := range payload.Default {
		if matchesAnyPayloadModelRule(rule.Models, modelIDs) {
			out = append(out, fmt.Sprintf("default[%d]", i))
		}
	}
	for i, rule := range payload.DefaultRaw {
		if matchesAnyPayloadModelRule(rule.Models, modelIDs) {
			out = append(out, fmt.Sprintf("default-raw[%d]", i))
		}
	}
	for i, rule := range payload.Override {
		if matchesAnyPayloadModelRule(rule.Models, modelIDs) {
			out = append(out, fmt.Sprintf("override[%d]", i))
		}
	}
	for i, rule := range payload.OverrideRaw {
		if matchesAnyPayloadModelRule(rule.Models, modelIDs) {
			out = append(out, fmt.Sprintf("override-raw[%d]", i))
		}
	}
	for i, rule := range payload.Replace {
		if matchesAnyPayloadModelRule(rule.Models, modelIDs) {
			out = append(out, fmt.Sprintf("replace[%d]", i))
		}
	}
	for i, rule := range payload.Filter {
		if matchesAnyPayloadModelRule(rule.Models, modelIDs) {
			out = append(out, fmt.Sprintf("filter[%d]", i))
		}
	}
	return out
}

func matchingRoutingRuleLabels(rules []config.RoutingRule, modelIDs []string) []string {
	out := []string{}
	for i, rule := range rules {
		if rule.Enabled != nil && !*rule.Enabled {
			continue
		}
		if rule.When == nil || !routingConditionMatchesModel(rule.When, modelIDs) {
			continue
		}
		label := strings.TrimSpace(rule.Name)
		if label == "" {
			label = fmt.Sprintf("routing-rule[%d]", i)
		}
		out = append(out, label)
	}
	return out
}

func routingConditionMatchesModel(cond *config.RoutingCondition, modelIDs []string) bool {
	if cond == nil {
		return false
	}
	if cond.Model != nil {
		for _, id := range modelIDs {
			if routingMatchMatches(cond.Model, id) {
				return true
			}
		}
		return false
	}
	if len(cond.All) > 0 {
		hasModelConstraint := false
		for i := range cond.All {
			sub := &cond.All[i]
			if !routingConditionHasModel(sub) {
				continue
			}
			hasModelConstraint = true
			if !routingConditionMatchesModel(sub, modelIDs) {
				return false
			}
		}
		return hasModelConstraint
	}
	if len(cond.Any) > 0 {
		for i := range cond.Any {
			if routingConditionMatchesModel(&cond.Any[i], modelIDs) {
				return true
			}
		}
		return false
	}
	if cond.Not != nil && routingConditionHasModel(cond.Not) {
		return !routingConditionMatchesModel(cond.Not, modelIDs)
	}
	return false
}

func routingConditionHasModel(cond *config.RoutingCondition) bool {
	if cond == nil {
		return false
	}
	if cond.Model != nil {
		return true
	}
	if cond.Not != nil {
		return routingConditionHasModel(cond.Not)
	}
	for i := range cond.All {
		if routingConditionHasModel(&cond.All[i]) {
			return true
		}
	}
	for i := range cond.Any {
		if routingConditionHasModel(&cond.Any[i]) {
			return true
		}
	}
	return false
}

func routingMatchMatches(match *config.RoutingMatch, value string) bool {
	if match == nil {
		return false
	}
	normVal := strings.ToLower(strings.TrimSpace(value))
	if normVal == "" {
		return false
	}
	if match.Is != "" {
		return strings.EqualFold(strings.TrimSpace(match.Is), value)
	}
	if match.Match != "" {
		return modelconfig.MatchExcludedModelPattern(strings.ToLower(strings.TrimSpace(match.Match)), normVal)
	}
	if match.Regex != "" {
		re, errCompile := regexp.Compile(match.Regex)
		return errCompile == nil && re.MatchString(value)
	}
	for _, item := range match.In {
		if strings.EqualFold(strings.TrimSpace(item), value) {
			return true
		}
	}
	return false
}

func splitTrimNonEmpty(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func uniqueNonEmptyStrings(values ...string) []string {
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, val := range values {
		trimmed := strings.TrimSpace(val)
		if trimmed == "" {
			continue
		}
		key := strings.ToLower(trimmed)
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, trimmed)
	}
	return out
}

func catalogSourceSnapshot(source string) gin.H {
	value := strings.TrimSpace(source)
	status := "default"
	if value == "disabled" {
		status = "disabled"
	} else if value != "" && value != "embed" {
		status = "custom"
	}
	return gin.H{"source": value, "status": status}
}

func containsString(values []string, value string) bool {
	for _, item := range values {
		if item == value {
			return true
		}
	}
	return false
}

func overrideFields(value registry.ModelOverride) []string {
	fields := []string{}
	if value.DisplayName != nil {
		fields = append(fields, "display-name")
	}
	if value.Description != nil {
		fields = append(fields, "description")
	}
	if value.MaxContextLength != nil {
		fields = append(fields, "max-context-length")
	}
	if value.MaxCompletionTokens != nil {
		fields = append(fields, "max-completion-tokens")
	}
	if value.Thinking != nil {
		fields = append(fields, "thinking")
	}
	if value.InputModalities != nil {
		fields = append(fields, "input-modalities")
	}
	if value.OutputModalities != nil {
		fields = append(fields, "output-modalities")
	}
	if value.WebSearch != nil {
		fields = append(fields, "web-search")
	}
	if value.CodexInstructions != nil {
		fields = append(fields, "codex-instructions")
	}
	for _, edits := range value.Channels {
		for _, field := range overrideFields(registry.ModelOverride{CapabilityOverride: edits}) {
			if !containsString(fields, field) {
				fields = append(fields, field)
			}
		}
	}
	sort.Strings(fields)
	return fields
}
