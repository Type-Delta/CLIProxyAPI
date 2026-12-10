package management

import (
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	opendesign "github.com/router-for-me/CLIProxyAPI/v8/internal/auth/opendesign"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/model"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

const opendesignPreflightURLBase = "https://amr-api.open-design.ai/api/v1/workspaces/"

func opendesignQuotaURL(auth *coreauth.Auth) string {
	workspace := strings.TrimSpace(authAttribute(auth, "workspace_id"))
	if workspace == "" && auth != nil {
		if value, ok := auth.Metadata["workspace_id"].(string); ok {
			workspace = strings.TrimSpace(value)
		}
	}
	return opendesignPreflightURLBase + url.PathEscape(workspace) + "/billing/preflight"
}
func opendesignQuotaHeaders(auth *coreauth.Auth) map[string]string {
	workspace := strings.TrimSpace(authAttribute(auth, "workspace_id"))
	if workspace == "" && auth != nil && auth.Metadata != nil {
		if value, ok := auth.Metadata["workspace_id"].(string); ok {
			workspace = strings.TrimSpace(value)
		}
	}
	return map[string]string{"Authorization": "Bearer $TOKEN$", "Accept": "application/json", "x-vela-workspace-id": workspace}
}
func parseOpenDesignPreflight(body []byte) (*opendesign.Preflight, error) {
	var out opendesign.Preflight
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("decode OpenDesign preflight: %w", err)
	}
	if strings.TrimSpace(out.WorkspaceID) == "" {
		return nil, fmt.Errorf("OpenDesign preflight is missing workspaceId")
	}
	return &out, nil
}
func opendesignQuotaReserveBars(body []byte) ([]coreauth.QuotaReserveBar, error) {
	parsed, err := parseOpenDesignPreflight(body)
	if err != nil {
		return nil, err
	}
	bars, err := parsed.Bars()
	if err != nil {
		return nil, err
	}
	out := make([]coreauth.QuotaReserveBar, 0, len(bars))
	for _, bar := range bars {
		out = append(out, coreauth.QuotaReserveBar{ID: bar.ID, RemainingPercent: bar.RemainingPercent, ResetAt: bar.ResetAt})
	}
	return out, nil
}
func parseOpenDesignGSRQuota(body []byte) ([]model.ProviderQuotaWindow, string, error) {
	parsed, err := parseOpenDesignPreflight(body)
	if err != nil {
		return nil, "", err
	}
	bars, err := parsed.Bars()
	if err != nil {
		return nil, "", err
	}
	windows := make([]model.ProviderQuotaWindow, 0, len(bars))
	for _, bar := range bars {
		used, limit := bar.Used, bar.Limit
		remaining := limit - used
		percent := 100 - bar.RemainingPercent/1
		reset := bar.ResetAt
		windows = append(windows, model.ProviderQuotaWindow{Label: strings.TrimPrefix(bar.ID, "opendesign-"), Limit: &limit, Used: &used, Remaining: &remaining, Percent: &percent, ResetsAt: &reset})
	}
	return windows, strings.TrimSpace(parsed.CodingPlan.Tier), nil
}
func opendesignQuotaBarsToWindows(body []byte) ([]model.ProviderQuotaWindow, error) {
	windows, _, err := parseOpenDesignGSRQuota(body)
	return windows, err
}
func opendesignPlanReset(windows []model.ProviderQuotaWindow) time.Time {
	var reset time.Time
	for _, w := range windows {
		if strings.EqualFold(w.Label, "weekly") && w.ResetsAt != nil {
			return *w.ResetsAt
		}
		if w.ResetsAt != nil && (reset.IsZero() || w.ResetsAt.Before(reset)) {
			reset = *w.ResetsAt
		}
	}
	return reset
}

// opendesignTokenForTarget picks the OpenDesign key for a management API call.
// $TOKEN$ defaults to the control key, which only the control plane accepts; a
// call to the inference host needs the runtime key instead.
func opendesignTokenForTarget(auth *coreauth.Auth, target string, token string) string {
	if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), opendesign.Provider) {
		return token
	}
	parsed, errParse := url.Parse(target)
	if errParse != nil {
		return token
	}
	runtimeHost := "amr-link.open-design.ai"
	if base, errBase := url.Parse(authAttribute(auth, "base_url")); errBase == nil && base.Host != "" {
		runtimeHost = base.Host
	}
	if !strings.EqualFold(parsed.Host, runtimeHost) {
		return token
	}
	for _, key := range []string{"runtime_key", "api_key"} {
		if value, ok := auth.Metadata[key].(string); ok && strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
		if value := strings.TrimSpace(authAttribute(auth, key)); value != "" {
			return value
		}
	}
	return token
}
