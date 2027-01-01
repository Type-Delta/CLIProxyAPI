package management

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

type inventoryResponsePayload struct {
	ObservedAt      string                           `json:"observed_at"`
	Catalogs        map[string]map[string]any        `json:"catalogs"`
	ChannelDefaults map[string]map[string]any        `json:"channel_defaults"`
	Credentials     []inventoryCredential            `json:"credentials"`
	CatalogModels   []inventoryCatalogModel          `json:"catalog_models"`
	SystemPrompts   []config.PayloadSystemPromptRule `json:"system_prompts"`
}

func TestGetModelsInventoryFullProjection(t *testing.T) {
	gin.SetMode(gin.TestMode)

	editedName := "Edited Shared Model"
	customCodexPrompt := "Custom Codex instructions"
	cfg := &config.Config{
		Models: registry.CatalogSources{
			Overrides: map[string]registry.ModelOverride{
				"inv-shared": {
					DisplayName:       &editedName,
					CodexInstructions: &customCodexPrompt,
				},
			},
		},
		OAuthExcludedModels: map[string][]string{
			"claude": {"inv-blocked"},
		},
		Payload: config.PayloadConfig{
			Default: []config.PayloadRule{
				{Models: []config.PayloadModelRule{{Name: "inv-shared"}}},
			},
			SystemPrompts: []config.PayloadSystemPromptRule{
				{
					ID:      "sp-shared",
					Name:    "Shared Policy",
					Models:  []config.PayloadModelRule{{Name: "inv-shared"}},
					Mode:    "prepend",
					Content: "Always verify.",
				},
				{
					ID:      "sp-other",
					Name:    "Other Policy",
					Models:  []config.PayloadModelRule{{Name: "unrelated-*"}},
					Mode:    "append",
					Content: "Other.",
				},
			},
		},
		Routing: config.RoutingConfig{
			Rules: []config.RoutingRule{
				{
					Name:    "route-shared",
					When:    &config.RoutingCondition{Model: &config.RoutingMatch{Match: "inv-sha*"}},
					RouteTo: []string{"cred-claude"},
				},
			},
		},
	}
	cfg.APIKeys = []config.APIKeyEntry{{Key: "client-proxy-secret-key", Label: "Client Key Should Not Leak"}}

	manager := coreauth.NewManager(nil, nil, nil)
	claudeAuth := &coreauth.Auth{
		ID:         "cred-claude",
		FileName:   "claude-team.json",
		Provider:   "claude",
		Label:      "Claude Team",
		Attributes: map[string]string{"auth_kind": "oauth"},
	}
	copilotAuth := &coreauth.Auth{
		ID:         "cred-copilot",
		FileName:   "copilot-work.json",
		Provider:   "copilot",
		Label:      "Copilot Work",
		Attributes: map[string]string{"auth_kind": "oauth", "excluded_models": "copilot/inv-off"},
	}
	for _, a := range []*coreauth.Auth{claudeAuth, copilotAuth} {
		if _, err := manager.Register(context.Background(), a); err != nil {
			t.Fatalf("register auth %s: %v", a.ID, err)
		}
	}

	reg := registry.GetGlobalRegistry()
	t.Cleanup(func() {
		reg.UnregisterClient("cred-claude")
		reg.UnregisterClient("cred-copilot")
	})

	claudeCandidates := []*registry.ModelInfo{
		{ID: "inv-shared", DisplayName: "Original Shared"},
		{ID: "inv-blocked", DisplayName: "Blocked Model"},
		{ID: "inv-orig", DisplayName: "Original Target"},
	}
	claudeActive := []*registry.ModelInfo{
		{ID: "inv-shared", DisplayName: editedName, CodexInstructions: customCodexPrompt, CodexInstructionsSource: "override"},
		{ID: "inv-alias", OAuthAlias: "inv-alias", OAuthAliasSource: "inv-orig", MetadataModelID: "inv-orig", DisplayName: "Aliased Target"},
	}
	if _, ok := reg.ReplaceClientModelsWithCandidates("cred-claude", "claude", reg.ClientRegistrationEpoch("cred-claude"), claudeActive, claudeCandidates); !ok {
		t.Fatal("ReplaceClientModelsWithCandidates(cred-claude) failed")
	}

	copilotCandidates := []*registry.ModelInfo{
		{ID: "copilot/inv-ns", SourceModelID: "copilot/inv-ns", MetadataModelID: "inv-ns", DisplayName: "NS Model"},
		{ID: "copilot/inv-off", SourceModelID: "copilot/inv-off", MetadataModelID: "inv-off", DisplayName: "Off Model"},
		{ID: "inv-shared", DisplayName: "Original Shared"},
	}
	copilotActive := []*registry.ModelInfo{
		{ID: "copilot/inv-ns", SourceModelID: "copilot/inv-ns", MetadataModelID: "inv-ns", DisplayName: "NS Model"},
		{ID: "inv-shared", DisplayName: editedName},
	}
	if _, ok := reg.ReplaceClientModelsWithCandidates("cred-copilot", "copilot", reg.ClientRegistrationEpoch("cred-copilot"), copilotActive, copilotCandidates); !ok {
		t.Fatal("ReplaceClientModelsWithCandidates(cred-copilot) failed")
	}

	h := NewHandlerWithoutConfigFilePath(cfg, manager)
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodGet, "/v8/management/models/inventory", nil)
	h.GetModelsInventory(c)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}

	var resp inventoryResponsePayload
	if err := json.Unmarshal(recorder.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}

	// Ensure client proxy api-keys are NEVER emitted as upstream credentials.
	for _, cred := range resp.Credentials {
		if cred.Provider == "api-key" || cred.Label == "Client Key Should Not Leak" {
			t.Fatalf("client access API key leaked into inventory credentials: %+v", cred)
		}
	}

	credByID := make(map[string]inventoryCredential, len(resp.Credentials))
	for _, cred := range resp.Credentials {
		credByID[cred.ID] = cred
	}
	claudeCred, ok := credByID["cred-claude"]
	if !ok {
		t.Fatalf("missing cred-claude in %+v", resp.Credentials)
	}
	if claudeCred.ExclusionPolicy != "inherits_channel" || claudeCred.AuthIndex == "" || claudeCred.Name != "claude-team.json" {
		t.Fatalf("unexpected claudeCred metadata: %+v", claudeCred)
	}
	copilotCred := credByID["cred-copilot"]
	if copilotCred.ExclusionPolicy != "custom_override" || len(copilotCred.ExcludedRules) != 1 || copilotCred.ExcludedRules[0] != "copilot/inv-off" {
		t.Fatalf("unexpected copilotCred exclusion metadata: %+v", copilotCred)
	}

	// Verify copilot/inv-ns is classified as "direct" (not "fork" just because of "/").
	for _, m := range copilotCred.Models {
		if m.PublicID == "copilot/inv-ns" && (m.RouteKind != "direct" || !m.Active) {
			t.Fatalf("copilot/inv-ns classified wrongly: %+v", m)
		}
		if m.PublicID == "copilot/inv-off" && (m.Active || m.InactiveReason != "credential_excluded" || m.MatchedRule != "copilot/inv-off") {
			t.Fatalf("copilot/inv-off exclusion classified wrongly: %+v", m)
		}
	}
	// Verify claude exclusions & replaced_by_alias classification.
	for _, m := range claudeCred.Models {
		switch m.PublicID {
		case "inv-blocked":
			if m.Active || m.InactiveReason != "channel_excluded" || m.MatchedRule != "inv-blocked" {
				t.Fatalf("inv-blocked classified wrongly: %+v", m)
			}
		case "inv-orig":
			if m.Active || m.InactiveReason != "replaced_by_alias" || m.MatchedRule != "inv-alias" {
				t.Fatalf("inv-orig replaced_by_alias classified wrongly: %+v", m)
			}
		case "inv-alias":
			if !m.Active || m.RouteKind != "alias" || m.UpstreamID != "inv-orig" {
				t.Fatalf("inv-alias classified wrongly: %+v", m)
			}
		}
	}

	modelByID := make(map[string]inventoryCatalogModel, len(resp.CatalogModels))
	for _, m := range resp.CatalogModels {
		modelByID[m.ID] = m
	}

	shared := modelByID["inv-shared"]
	if shared.Status != "multi_provider" || shared.BackingCount != 2 || shared.TotalCount != 2 || shared.ExcludedCount != 0 {
		t.Fatalf("inv-shared counts/status wrong: %+v", shared)
	}
	if shared.Defaults == nil || shared.Defaults.DisplayName != "Original Shared" {
		t.Fatalf("inv-shared defaults should be pre-override 'Original Shared', got: %+v", shared.Defaults)
	}
	if shared.Effective == nil || shared.Effective.DisplayName != editedName || shared.Effective.CodexInstructions != customCodexPrompt {
		t.Fatalf("inv-shared effective metadata wrong: %+v", shared.Effective)
	}
	if len(shared.MatchingSystemPrompts) != 1 || shared.MatchingSystemPrompts[0] != "sp-shared" {
		t.Fatalf("inv-shared matching_system_prompts = %v, want [sp-shared]", shared.MatchingSystemPrompts)
	}
	if len(shared.MatchingPayloadRules) != 1 || shared.MatchingPayloadRules[0] != "default[0]" {
		t.Fatalf("inv-shared matching_payload_rules = %v, want [default[0]]", shared.MatchingPayloadRules)
	}
	if len(shared.MatchingRoutingRules) != 1 || shared.MatchingRoutingRules[0] != "route-shared" {
		t.Fatalf("inv-shared matching_routing_rules = %v, want [route-shared]", shared.MatchingRoutingRules)
	}

	aliasModel := modelByID["inv-alias"]
	if aliasModel.Status != "alias" || len(aliasModel.MatchingSystemPrompts) != 0 {
		t.Fatalf("inv-alias wrong: %+v", aliasModel)
	}

	blocked := modelByID["inv-blocked"]
	if blocked.Status != "unadvertised" || blocked.BackingCount != 0 || blocked.ExcludedCount != 1 {
		t.Fatalf("inv-blocked wrong: %+v", blocked)
	}
}

func TestGetModelsInventoryReportsMetadataPerChannel(t *testing.T) {
	gin.SetMode(gin.TestMode)

	manager := coreauth.NewManager(nil, nil, nil)
	for _, a := range []*coreauth.Auth{
		{ID: "src-a", Provider: "claude", Attributes: map[string]string{"auth_kind": "oauth"}},
		{ID: "src-b1", Provider: "codex", Attributes: map[string]string{"auth_kind": "oauth"}},
		{ID: "src-b2", Provider: "codex", Attributes: map[string]string{"auth_kind": "oauth"}},
		{ID: "src-b3", Provider: "codex", Attributes: map[string]string{"auth_kind": "oauth"}},
	} {
		if _, err := manager.Register(context.Background(), a); err != nil {
			t.Fatalf("register auth %s: %v", a.ID, err)
		}
	}

	reg := registry.GetGlobalRegistry()
	register := func(id, provider string, active, candidates []*registry.ModelInfo) {
		t.Helper()
		t.Cleanup(func() { reg.UnregisterClient(id) })
		if _, ok := reg.ReplaceClientModelsWithCandidates(id, provider, reg.ClientRegistrationEpoch(id), active, candidates); !ok {
			t.Fatalf("register models for %s", id)
		}
	}
	// One channel reports no modalities; the other serves the model through an alias and does.
	// The override on the active entry must not be mistaken for the channel's own answer.
	register("src-a", "claude",
		[]*registry.ModelInfo{{ID: "src-model", ContextLength: 1000, SupportedInputModalities: []string{"overridden"}}},
		[]*registry.ModelInfo{{ID: "src-model", ContextLength: 1000}})
	aliased := func(modalities ...string) ([]*registry.ModelInfo, []*registry.ModelInfo) {
		return []*registry.ModelInfo{{ID: "src-model", OAuthAlias: "src-model", OAuthAliasSource: "src-model-upstream", MetadataModelID: "src-model-upstream"}},
			[]*registry.ModelInfo{{ID: "src-model-upstream", ContextLength: 2000, SupportedInputModalities: modalities, CodexInstructions: "long prompt"}}
	}
	for _, id := range []string{"src-b1", "src-b2"} {
		active, candidates := aliased("text", "image")
		register(id, "codex", active, candidates)
	}
	// This credential lists the model without serving it, so its answer stays out.
	register("src-b3", "codex", nil, []*registry.ModelInfo{
		{ID: "src-model", ContextLength: 3000},
		{ID: "src-idle", ContextLength: 4000},
	})

	output, own := 500, 700
	cfg := &config.Config{OAuthSettings: map[string][]config.OAuthModelSetting{"codex": {{Name: "src-model-upstream", MaxContextLength: 1500}}}}
	cfg.Models.Overrides = map[string]registry.ModelOverride{"src-model": {
		CapabilityOverride: registry.CapabilityOverride{MaxCompletionTokens: &output},
		Channels:           map[string]registry.CapabilityOverride{"claude": {MaxContextLength: &own}},
	}}
	h := NewHandlerWithoutConfigFilePath(cfg, manager)
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodGet, "/v8/management/models/inventory", nil)
	h.GetModelsInventory(c)
	var resp inventoryResponsePayload
	if err := json.Unmarshal(recorder.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	sources := make(map[string][]inventoryMetadataSource)
	for _, model := range resp.CatalogModels {
		sources[model.ID] = model.MetadataSources
	}

	got := sources["src-model"]
	if len(got) != 2 {
		t.Fatalf("sources = %+v, want one per channel", got)
	}
	if got[0].Channel != "claude" || got[0].Metadata.MaxContextLength != 1000 || got[0].Metadata.InputModalities != nil {
		t.Fatalf("claude source = %+v %+v", got[0], got[0].Metadata)
	}
	if got[1].Channel != "codex" || got[1].UpstreamID != "src-model-upstream" || len(got[1].CredentialIDs) != 2 ||
		len(got[1].Metadata.InputModalities) != 2 || got[1].Metadata.CodexInstructions != "" {
		t.Fatalf("codex source = %+v %+v", got[1], got[1].Metadata)
	}
	// What a channel inherits includes everything but its own override.
	if in := got[0].Inherited; in.MaxContextLength != 1000 || in.MaxCompletionTokens != 500 {
		t.Fatalf("claude inherits %+v", in)
	}
	if in := got[1].Inherited; in.MaxContextLength != 1500 || in.MaxCompletionTokens != 500 {
		t.Fatalf("codex inherits %+v", in)
	}
	for _, model := range resp.CatalogModels {
		if model.ID == "src-model" && (strings.Join(model.EditedFields, ",") != "max-completion-tokens,max-context-length" ||
			*model.Override.Channels["claude"].MaxContextLength != own) {
			t.Fatalf("override = %+v, edited = %v", model.Override, model.EditedFields)
		}
	}
	// Nobody serves this one, so the credential that lists it is the only source there is.
	if idle := sources["src-idle"]; len(idle) != 1 || idle[0].Metadata.MaxContextLength != 4000 {
		t.Fatalf("idle sources = %+v", idle)
	}
}

func TestGetModelsInventoryAppliesOverridesUnderThePublicName(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const upstream = "claude-haiku-5-5"
	limits := map[string]int{"team/" + upstream: 4321, "inv-fast": 1234}
	cfg := &config.Config{}
	cfg.Models.Overrides = map[string]registry.ModelOverride{}
	for id, limit := range limits {
		cfg.Models.Overrides[id] = registry.ModelOverride{CapabilityOverride: registry.CapabilityOverride{MaxContextLength: &limit}}
	}
	limits["team/inv-fast"] = limits["inv-fast"]

	manager := coreauth.NewManager(nil, nil, nil)
	if _, err := manager.Register(context.Background(), &coreauth.Auth{ID: "named", Provider: "claude", Prefix: "team", Attributes: map[string]string{"auth_kind": "oauth"}}); err != nil {
		t.Fatal(err)
	}
	reg := registry.GetGlobalRegistry()
	t.Cleanup(func() { reg.UnregisterClient("named") })
	if _, ok := reg.ReplaceClientModelsWithCandidates("named", "claude", reg.ClientRegistrationEpoch("named"), []*registry.ModelInfo{
		{ID: upstream},
		{ID: "team/" + upstream, UnprefixedID: upstream, MetadataModelID: upstream},
		{ID: "inv-fast", OAuthAlias: "inv-fast", OAuthAliasSource: upstream, MetadataModelID: upstream},
		{ID: "team/inv-fast", UnprefixedID: "inv-fast", OAuthAlias: "inv-fast", OAuthAliasSource: upstream, MetadataModelID: upstream},
	}, []*registry.ModelInfo{{ID: upstream, ContextLength: 9000}}); !ok {
		t.Fatal("register models")
	}

	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodGet, "/v8/management/models/inventory", nil)
	NewHandlerWithoutConfigFilePath(cfg, manager).GetModelsInventory(c)
	var resp inventoryResponsePayload
	if err := json.Unmarshal(recorder.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	seen := 0
	for _, model := range resp.CatalogModels {
		want, edited := limits[model.ID]
		if model.ID == upstream && (model.Override != nil || model.Effective.MaxContextLength != model.Defaults.MaxContextLength) {
			t.Errorf("%s took the override of another name: %+v", model.ID, model.Effective)
		}
		if !edited {
			continue
		}
		seen++
		if model.Override == nil || model.Effective.MaxContextLength != want || model.MetadataSources[0].Inherited.MaxContextLength != want {
			t.Errorf("%s: override %+v, effective %+v, sources %+v", model.ID, model.Override, model.Effective, model.MetadataSources)
		}
	}
	if seen != len(limits) {
		t.Errorf("found %d of %d models", seen, len(limits))
	}
}
