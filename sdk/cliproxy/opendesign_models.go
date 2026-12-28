package cliproxy

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/MoeForge/moego/json"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

type openDesignModelsResponse struct {
	Data []openDesignModel `json:"data"`
}
type openDesignModel struct {
	ID           string `json:"id"`
	Object       string `json:"object"`
	OwnedBy      string `json:"owned_by"`
	Enabled      bool   `json:"enabled"`
	Architecture struct {
		Input  []string `json:"input_modalities"`
		Output []string `json:"output_modalities"`
	} `json:"architecture"`
	Metadata struct {
		Context int `json:"context_limit"`
		Output  int `json:"output_budget"`
	} `json:"metadata"`
}

func openDesignString(auth *coreauth.Auth, key string) string {
	if auth == nil {
		return ""
	}
	if auth.Metadata != nil {
		if v, ok := auth.Metadata[key].(string); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	if auth.Attributes != nil {
		return strings.TrimSpace(auth.Attributes[key])
	}
	return ""
}
func (s *Service) opendesignModelsForAuth(ctx context.Context, cfg *config.Config, auth *coreauth.Auth) ([]*ModelInfo, error) {
	if auth == nil {
		return nil, fmt.Errorf("opendesign model discovery requires auth")
	}
	token := openDesignString(auth, "runtime_key")
	if token == "" {
		token = openDesignString(auth, "api_key")
	}
	if token == "" {
		return nil, fmt.Errorf("opendesign runtime key is missing")
	}
	endpoint := openDesignString(auth, "base_url")
	if endpoint == "" {
		endpoint = "https://amr-link.open-design.ai/v1"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(endpoint, "/")+"/models", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	if workspaceID := openDesignString(auth, "workspace_id"); workspaceID != "" {
		req.Header.Set("x-vela-workspace-id", workspaceID)
	}
	client := helps.NewProxyAwareHTTPClient(ctx, cfg, auth, 0)
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("opendesign models returned status %d", resp.StatusCode)
	}
	var catalog openDesignModelsResponse
	if err := json.NewDecoder(resp.Body).Decode(&catalog); err != nil {
		return nil, err
	}
	out := make([]*ModelInfo, 0, len(catalog.Data))
	for _, m := range catalog.Data {
		if !m.Enabled || strings.TrimSpace(m.ID) == "" {
			continue
		}
		info := &registry.ModelInfo{ID: m.ID, Object: m.Object, OwnedBy: m.OwnedBy, Type: "openai", ContextLength: m.Metadata.Context, MaxContextLength: m.Metadata.Context, MaxCompletionTokens: m.Metadata.Output, InputTokenLimit: m.Metadata.Context, OutputTokenLimit: m.Metadata.Output, SupportedInputModalities: m.Architecture.Input, SupportedOutputModalities: m.Architecture.Output}
		out = append(out, info)
	}
	return out, nil
}

func opendesignStaticModels() []*ModelInfo {
	ids := []string{"claude-haiku-5.5", "deepseek-v4-flash", "deepseek-v4-flash-vision-exp", "deepseek-v4-pro", "deepseek-v4.1-flash", "deepseek-v4.1-flash-eco", "glm-5.3-flash", "glm-5.4", "gpt-6-luna", "happywan-lite", "hy4-preview", "kimi-k2.7-code", "magi-2", "mimo-v2.6-flash", "mimo-v2.6-pro", "minimax-m3.1-flash", "minimax-m4", "muse-ember-1.1", "nano-banana-3-lite"}
	out := make([]*ModelInfo, 0, len(ids))
	for _, id := range ids {
		out = append(out, &registry.ModelInfo{ID: id, Object: "model", OwnedBy: "vela", Type: "openai"})
	}
	return out
}
