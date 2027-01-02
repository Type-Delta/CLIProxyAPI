package management

import (
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/credentialweight"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/routing"
)

var routingClientTypes = []string{"claude", "codex", "opencode", "pi", "agy", "gemini", "generic"}

type routingCredential struct {
	ID                    string                  `json:"id"`
	Label                 string                  `json:"label"`
	Name                  string                  `json:"name,omitempty"`
	Provider              string                  `json:"provider"`
	Kind                  string                  `json:"kind"`
	Priority              int                     `json:"priority"`
	Weight                int64                   `json:"weight"`
	Disabled              bool                    `json:"disabled"`
	Status                string                  `json:"status,omitempty"`
	Prefix                string                  `json:"prefix"`
	Cooldowns             []coreauth.CooldownView `json:"cooldowns"`
	LoadLimit             map[string]int          `json:"load_limit,omitempty"`
	LoadPool              string                  `json:"load_pool"`
	LoadInFlight          int                     `json:"load_in_flight"`
	LoadInFlightSelf      int                     `json:"load_in_flight_self"`
	LoadLimitEffective    int                     `json:"load_limit_effective"`
	LoadLimitSource       string                  `json:"load_limit_source"`
	LoadRPMPool           string                  `json:"load_rpm_pool"`
	LoadRPMUsed           int                     `json:"load_rpm_used"`
	LoadRPMUsedSelf       int                     `json:"load_rpm_used_self"`
	LoadRPMLimitEffective int                     `json:"load_rpm_limit_effective"`
	LoadRPMLimitSource    string                  `json:"load_rpm_limit_source"`
	routingCredentialDetail
}

// routingCredentialDetail is the secret-free health and identity context the
// panel shows when an operator inspects a credential. API keys are never
// included; Account is an OAuth email and BaseURL an upstream endpoint.
type routingCredentialDetail struct {
	Account         string     `json:"account,omitempty"`
	BaseURL         string     `json:"base_url,omitempty"`
	StatusMessage   string     `json:"status_message,omitempty"`
	Unavailable     bool       `json:"unavailable,omitempty"`
	NextRetryAfter  *time.Time `json:"next_retry_after,omitempty"`
	ErrorCode       string     `json:"error_code,omitempty"`
	ErrorMessage    string     `json:"error_message,omitempty"`
	ErrorHTTPStatus int        `json:"error_http_status,omitempty"`
	QuotaExceeded   bool       `json:"quota_exceeded,omitempty"`
	QuotaReason     string     `json:"quota_reason,omitempty"`
	RequiresSignIn  bool       `json:"requires_sign_in,omitempty"`
	LastRefresh     *time.Time `json:"last_refresh,omitempty"`
	Success         int64      `json:"success"`
	Failed          int64      `json:"failed"`
}

// displayBaseURL keeps only an endpoint's scheme, host, and path. Userinfo, query,
// and fragment can carry credentials (e.g. ?key=...), and read-only management keys
// cannot otherwise read provider configuration.
func displayBaseURL(raw string) string {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return ""
	}
	return (&url.URL{Scheme: parsed.Scheme, Host: parsed.Host, Path: parsed.Path}).String()
}

// routingCredentialDetails reuses the auth-file status reconciliation so the
// routing view and Auth Files agree on why a credential is unavailable.
func routingCredentialDetails(auth *coreauth.Auth, now time.Time) routingCredentialDetail {
	unavailable, _, statusMessage, nextRetry := reconcileAuthFileCooldownState(auth, now)
	detail := routingCredentialDetail{
		Account:        authEmail(auth),
		BaseURL:        displayBaseURL(authAttribute(auth, "base_url")),
		StatusMessage:  coreauth.SanitizeRenewalMessage(statusMessage),
		Unavailable:    unavailable,
		QuotaExceeded:  auth.Quota.Exceeded,
		QuotaReason:    coreauth.SanitizeRenewalMessage(auth.Quota.Reason),
		RequiresSignIn: auth.RequiresSignIn,
		Success:        auth.Success,
		Failed:         auth.Failed,
	}
	if nextRetry.After(now) {
		retry := nextRetry.UTC()
		detail.NextRetryAfter = &retry
	}
	if auth.LastError != nil {
		detail.ErrorCode = auth.LastError.Code
		detail.ErrorMessage = coreauth.SanitizeRenewalMessage(auth.LastError.Message)
		detail.ErrorHTTPStatus = auth.LastError.HTTPStatus
	}
	if !auth.LastRefreshedAt.IsZero() {
		refreshed := auth.LastRefreshedAt.UTC()
		detail.LastRefresh = &refreshed
	}
	return detail
}

type routingCredentialsResponse struct {
	ObservedAt  time.Time           `json:"observed_at"`
	HomeMode    bool                `json:"home_mode"`
	Credentials []routingCredential `json:"credentials"`
	ClientTypes []string            `json:"client_types"`
}

// GetRoutingCredentials returns the secret-free credential catalogue used by routing rules.
func (h *Handler) GetRoutingCredentials(c *gin.Context) {
	if h.authManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "core auth manager unavailable"})
		return
	}
	observedAt := time.Now().UTC()
	homeMode := h.authManager.HomeEnabled()
	auths := h.authManager.List()
	credentials := make([]routingCredential, 0, len(auths))
	for _, auth := range auths {
		if auth == nil {
			continue
		}
		kind := "oauth"
		if auth.AuthKind() == coreauth.AuthKindAPIKey {
			kind = "api-key"
		}
		name := ""
		if kind == "api-key" {
			name = authAttribute(auth, "name")
		}
		weight, hasWeight := auth.RoutingWeight()
		if !hasWeight {
			weight = credentialweight.Default
		}
		var cooldowns []coreauth.CooldownView
		if !homeMode {
			cooldowns = coreauth.CooldownSnapshotForAuth(auth, observedAt)
		}
		load, _ := h.authManager.LoadLimitStatus(auth.ID)
		explicitLimit := load.ExplicitConfigMap()
		credentials = append(credentials, routingCredential{
			ID:                      auth.ID,
			Label:                   routingCredentialLabel(auth),
			Name:                    name,
			Provider:                auth.Provider,
			Kind:                    kind,
			Priority:                routingCredentialPriority(auth),
			Weight:                  weight,
			Disabled:                auth.Disabled || auth.Status == coreauth.StatusDisabled,
			Status:                  string(auth.Status),
			Prefix:                  auth.Prefix,
			Cooldowns:               cooldowns,
			LoadLimit:               explicitLimit,
			LoadPool:                load.Pool,
			LoadInFlight:            load.InFlight,
			LoadInFlightSelf:        load.InFlightSelf,
			LoadLimitEffective:      load.EffectiveLimit,
			LoadLimitSource:         load.Source,
			LoadRPMPool:             load.RPMPool,
			LoadRPMUsed:             load.RPMUsed,
			LoadRPMUsedSelf:         load.RPMUsedSelf,
			LoadRPMLimitEffective:   load.RPMEffectiveLimit,
			LoadRPMLimitSource:      load.RPMSource,
			routingCredentialDetail: routingCredentialDetails(auth, observedAt),
		})
	}
	sort.Slice(credentials, func(i, j int) bool {
		if credentials[i].Provider != credentials[j].Provider {
			return credentials[i].Provider < credentials[j].Provider
		}
		return credentials[i].ID < credentials[j].ID
	})
	c.JSON(http.StatusOK, routingCredentialsResponse{
		HomeMode:    homeMode,
		ObservedAt:  observedAt,
		Credentials: credentials,
		ClientTypes: append([]string(nil), routingClientTypes...),
	})
}

type routingDryRunInput struct {
	SourceFormat        string            `json:"source_format"`
	DownstreamWebsocket bool              `json:"downstream_websocket"`
	Model               string            `json:"model"`
	APIKey              string            `json:"api_key"`
	LegacyAPIKeyLabel   json.RawMessage   `json:"api_key_label"`
	ClientType          string            `json:"client_type"`
	Headers             map[string]string `json:"headers"`
	SessionID           string            `json:"session_id"`
	Rules               json.RawMessage   `json:"rules"`
}

// PostRoutingDryRun simulates one routing decision without changing runtime state.
func (h *Handler) PostRoutingDryRun(c *gin.Context) {
	if h.authManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "core auth manager unavailable"})
		return
	}
	data, err := readBoundedBody(c, 1<<20)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}
	var input routingDryRunInput
	if err = json.Unmarshal(data, &input); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}
	if input.LegacyAPIKeyLabel != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "api_key_label was renamed to api_key", "path": "api_key"})
		return
	}

	if strings.TrimSpace(input.Model) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "model is required", "path": "model"})
		return
	}

	if err = (routing.DryRunRequest{SourceFormat: input.SourceFormat}).ValidateSourceFormat(); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error(), "path": "source_format"})
		return
	}
	cfg := h.routingConfigSnapshot()
	keyID, found, ambiguous := routingAPIKeyID(cfg, input.APIKey)
	if ambiguous {
		c.JSON(http.StatusBadRequest, gin.H{"error": "api_key matches more than one configured key", "path": "api_key"})
		return
	}
	if !found {
		c.JSON(http.StatusBadRequest, gin.H{"error": "unknown api_key; expected a configured label, key ID, or key secret", "path": "api_key"})
		return
	}

	warnings := make([]string, 0)
	var draft *routing.RuleSet
	rulesForWarnings := cfg.Routing.Rules
	if input.Rules != nil {
		if err = config.ValidateRoutingRulesJSON(input.Rules); err != nil {
			writeRoutingValidationError(c, err)
			return
		}
		var rules []config.RoutingRule
		if err = json.Unmarshal(input.Rules, &rules); err != nil {
			writeRoutingValidationError(c, fmt.Errorf("routing.rules: %w", err))
			return
		}
		rulesForWarnings = rules
		draftConfig := cfg.CloneForRuntime()
		draftConfig.Routing.Rules = rules
		draft, warnings, err = routing.Compile(draftConfig)
		if err != nil {
			writeRoutingValidationError(c, err)
			return
		}
	}

	headers := make(http.Header, len(input.Headers))
	for name, value := range input.Headers {
		headers.Add(name, value)
	}
	req := routing.DryRunRequest{
		SourceFormat:        handlers.RoutingDryRunSourceFormat(input.SourceFormat, input.Model),
		DownstreamWebsocket: input.DownstreamWebsocket,
		Model:               input.Model,
		KeyID:               keyID,
		ClientType:          input.ClientType,
		Headers:             headers,
		SessionID:           input.SessionID,
		Rules:               draft,
	}
	projection, err := h.authManager.DryRunRouteWithProjection(c.Request.Context(), req)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "routing dry run failed"})
		return
	}
	trace := projection.Trace
	labels := make(map[string]string)
	credentialIDs := make(map[string]struct{})
	for _, auth := range h.authManager.List() {
		if auth != nil {
			labels[auth.ID] = routingCredentialLabel(auth)
			credentialIDs[auth.ID] = struct{}{}
		}
	}
	for ruleIndex, rule := range rulesForWarnings {
		for targetIndex, target := range rule.RouteTo {
			if _, ok := credentialIDs[target]; !ok {
				warnings = append(warnings, fmt.Sprintf("routing.rules[%d].route-to[%d]: unknown credential %q", ruleIndex, targetIndex, target))
			}
		}
	}
	service, _ := h.analyticsServiceForRead()
	identityProvider, _ := service.(interface {
		CredentialID(provider, authIndex, authID string) (*string, error)
	})
	if trace != nil {
		for index := range trace.Candidates {
			candidate := &trace.Candidates[index]
			candidate.Label = labels[candidate.ID]
			if identityProvider != nil && trace.Affinity != nil && trace.Affinity.Bound == index {
				if id, errIdentity := identityProvider.CredentialID(candidate.Provider, candidate.AuthIndex, candidate.ID); errIdentity == nil && id != nil {
					candidate.AnalyticsID = *id
				}
			}
		}
	}
	result := handlers.NewBaseAPIHandlers(&cfg.SDKConfig, h.authManager).ProjectRoutingDryRunResult(req, projection)
	c.JSON(http.StatusOK, gin.H{"result": result, "trace": trace, "warnings": warnings})
}

func (h *Handler) routingConfigSnapshot() *config.Config {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cfg == nil {
		return &config.Config{}
	}
	return h.cfg.CloneForRuntime()
}

// routingAPIKeyID resolves a configured label, full key ID, or raw key to its stable identity.
func routingAPIKeyID(cfg *config.Config, apiKey string) (id string, found, ambiguous bool) {
	apiKey = strings.TrimSpace(apiKey)
	if apiKey == "" {
		return "", true, false
	}
	if cfg == nil {
		return "", false, false
	}
	apiKeyID := config.APIKeyID(apiKey)
	for _, entry := range cfg.APIKeys {
		candidate := config.APIKeyID(entry.Key)
		if !strings.EqualFold(entry.Label, apiKey) && !strings.EqualFold(candidate, apiKey) && candidate != apiKeyID {
			continue
		}
		if found && candidate != id {
			return "", true, true
		}
		id = candidate
		found = true
	}
	return id, found, false
}

func routingCredentialLabel(auth *coreauth.Auth) string { return coreauth.CredentialLabel(auth) }

func routingCredentialPriority(auth *coreauth.Auth) int {
	if auth == nil {
		return 0
	}
	if raw := strings.TrimSpace(authAttribute(auth, "priority")); raw != "" {
		if value, err := strconv.Atoi(raw); err == nil {
			return value
		}
	}
	if auth.Metadata != nil {
		if raw, ok := auth.Metadata["priority"]; ok {
			switch value := raw.(type) {
			case int:
				return value
			case int32:
				return int(value)
			case int64:
				return int(value)
			case float64:
				return int(value)
			case string:
				if parsed, err := strconv.Atoi(strings.TrimSpace(value)); err == nil {
					return parsed
				}
			}
		}
	}
	return 0
}

func writeRoutingValidationError(c *gin.Context, err error) {
	message := "invalid routing rules"
	path := "routing.rules"
	if err != nil {
		if parsedPath, reason, ok := strings.Cut(err.Error(), ": "); ok {
			path, message = parsedPath, reason
		} else {
			message = err.Error()
		}
	}
	c.JSON(http.StatusBadRequest, gin.H{"error": message, "path": path})
}
