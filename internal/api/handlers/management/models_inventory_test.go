package management

import (
	"context"
	"net/http"
	"net/http/httptest"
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
