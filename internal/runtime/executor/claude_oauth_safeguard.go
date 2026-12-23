package executor

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/claudecapture"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
	log "github.com/sirupsen/logrus"
)

type claudeOAuthSafeguardError struct {
	statusErr
	requestScoped    bool
	credentialScoped bool
}

const claudeOAuthSafeguardGuidance = "OAuth safeguard protects this credential by requiring the supported Claude Code request format. A wrong or outdated harness/client is the usual cause. Update it and retry."

func (e claudeOAuthSafeguardError) IsRequestScoped() bool    { return e.requestScoped }
func (e claudeOAuthSafeguardError) IsCredentialScoped() bool { return e.credentialScoped }

func newClaudeOAuthSafeguardError(message string) error {
	return newClaudeOAuthSafeguardErrorWithReference(message, message, "")
}

func newClaudeOAuthSafeguardErrorWithReason(message, reason string) error {
	return newClaudeOAuthSafeguardErrorWithReference(message, reason, "")
}

func newClaudeOAuthSafeguardErrorWithReference(message, reason, referenceVersion string) error {
	message += " " + claudeOAuthSafeguardGuidance
	if strings.TrimSpace(referenceVersion) == "" {
		message += " (reference Claude Code version unavailable)"
	} else {
		message += fmt.Sprintf(" (reference Claude Code %s)", strings.TrimSpace(referenceVersion))
	}
	log.WithField("reason", reason).Warn("Claude OAuth safeguard rejected request")
	return claudeOAuthSafeguardError{statusErr: statusErr{code: http.StatusForbidden, msg: message}, requestScoped: true}
}

func newClaudeOAuthSafeguardUnavailableError(message string) error {
	return claudeOAuthSafeguardError{
		statusErr:        statusErr{code: http.StatusServiceUnavailable, msg: message},
		credentialScoped: true,
	}
}

type claudeOAuthSafeguard struct {
	profile *claudecapture.Profile
}

func (s *claudeOAuthSafeguard) reject(message, reason string) error {
	if s == nil || s.profile == nil {
		return newClaudeOAuthSafeguardErrorWithReason(message, reason)
	}
	return newClaudeOAuthSafeguardErrorWithReference(message, reason, s.profile.ClaudeVersion)
}

// loadClaudeOAuthSafeguard runs only for direct Anthropic requests using real
// Claude OAuth credentials. Captured headers validate the wire profile without
// changing the configured Claude header defaults.
func (e *ClaudeExecutor) loadClaudeOAuthSafeguard(baseURL, apiKey string) (*config.Config, *claudeOAuthSafeguard, error) {
	if e.cfg == nil || e.cfg.Home.Enabled || !e.cfg.ClaudeHeaderDefaults.OAuthSafeguard ||
		!isClaudeOAuthToken(apiKey) || !isAnthropicUpstreamBase(baseURL) {
		return claudeOAuthDetectionConfig(e.cfg), nil, nil
	}
	load := e.oauthSafeguardLoader
	if load == nil {
		load = claudecapture.LoadCurrent
	}
	profile, errLoad := load()
	if errLoad != nil {
		return nil, nil, newClaudeOAuthSafeguardUnavailableError(
			"Claude OAuth safeguard requires a current Claude Code capture, but CPA does not have a private one. Open CPAMC Config → Advanced → Claude OAuth safeguard and choose Re-run capture, then retry. Details: " + errLoad.Error(),
		)
	}
	if profile == nil {
		return nil, nil, newClaudeOAuthSafeguardUnavailableError("Claude OAuth safeguard requires a current Claude Code capture, but CPA does not have a private one. Open CPAMC Config → Advanced → Claude OAuth safeguard and choose Re-run capture, then retry.")
	}
	if profile.Headers["User-Agent"] == "" {
		return nil, nil, newClaudeOAuthSafeguardUnavailableError("Claude OAuth safeguard has an invalid private Claude Code reference because it lacks User-Agent. Open CPAMC Config → Advanced → Claude OAuth safeguard and choose Re-run capture, then retry.")
	}
	return e.cfg, &claudeOAuthSafeguard{profile: profile}, nil
}

// claudeOAuthDetectionConfig keeps the full runtime configuration available to
// header reconstruction while preventing an enabled safeguard from relaxing
// client detection on requests that are outside its OAuth scope.
func claudeOAuthDetectionConfig(cfg *config.Config) *config.Config {
	if cfg == nil || !cfg.ClaudeHeaderDefaults.OAuthSafeguard {
		return cfg
	}
	copyCfg := *cfg
	copyCfg.ClaudeHeaderDefaults.OAuthSafeguard = false
	return &copyCfg
}

func (s *claudeOAuthSafeguard) checkIncoming(source sdktranslator.Format, headers http.Header, detection helps.ClaudeCodeRequestDetection) error {
	if s == nil {
		return nil
	}
	userAgent := strings.TrimSpace(headers.Get("User-Agent"))
	if !helps.ValidClaudeCodeUserAgent(userAgent) {
		return s.reject(
			fmt.Sprintf("Claude OAuth safeguard flagged this request because Claude expects User-Agent to be 'claude-cli/X.X.X' but received '%s'.", userAgent),
			"client User-Agent does not match claude-cli/X.X.X",
		)
	}
	if source != sdktranslator.FormatClaude {
		return s.reject(
			fmt.Sprintf("Claude OAuth safeguard requires a native Claude Messages client; expected a claude-cli/X.X.X User-Agent, received %q", userAgent),
			"request source is not Claude Messages",
		)
	}
	if !detection.NativeClient {
		return s.reject(
			fmt.Sprintf("Claude OAuth safeguard requires a supported Claude Code client entrypoint (cli, sdk, sdk-cli, sdk-ts, sdk-py, claude-vscode, claude-desktop, or a configured custom identity); received %q.", detection.Entrypoint),
			"client entrypoint is not supported for native Claude Code requests",
		)
	}
	if !detection.Confirmed {
		message, reason := "Claude OAuth safeguard requires a matching Claude Code request profile.", "native Claude Code request signals were not confirmed"
		switch {
		case !detection.XAppCLI:
			xApp := strings.TrimSpace(headers.Get("X-App"))
			message, reason = fmt.Sprintf("Claude OAuth safeguard expects X-App to be 'cli'; received %q.", xApp), "client X-App is not cli"
		case !detection.BetasPresent && !detection.HelperProfile:
			message, reason = "Claude OAuth safeguard expects the Claude Code beta or a supported native helper request.", "client lacks Claude Code beta and supported helper profile"
		case !detection.MetadataUserID:
			message, reason = "Claude OAuth safeguard expects valid Claude Code session metadata.", "client session metadata is missing or invalid"
		}
		return s.reject(
			message,
			reason,
		)
	}
	for name, want := range s.profile.Headers {
		if name == "Anthropic-Beta" || name == "User-Agent" ||
			name == "X-Stainless-Package-Version" || name == "X-Stainless-Runtime-Version" ||
			name == "X-Stainless-OS" || name == "X-Stainless-Arch" {
			continue
		}
		if headers.Get(name) != want {
			return s.reject(
				"Claude OAuth safeguard rejected client header "+name,
				"client header does not match captured reference: "+name,
			)
		}
	}
	return nil
}

func (s *claudeOAuthSafeguard) checkOutbound(req *http.Request, body []byte, countTokens, helperProfile bool) error {
	if s == nil {
		return nil
	}
	if req == nil || req.URL == nil || !isAnthropicUpstreamURL(req.URL) {
		return s.reject("Claude OAuth safeguard rejected the upstream destination", "Claude OAuth safeguard rejected the upstream destination")
	}
	if got := strings.TrimSpace(req.Header.Get("Authorization")); !strings.HasPrefix(got, "Bearer ") {
		return s.reject("Claude OAuth safeguard requires OAuth bearer authentication", "Claude OAuth safeguard requires OAuth bearer authentication")
	}
	if !helperProfile && !claudeRequestedBetas(req.Header.Get("Anthropic-Beta"), nil)[claudeCodeBeta] {
		return s.reject("Claude OAuth safeguard requires the Claude Code beta", "Claude OAuth safeguard requires the Claude Code beta")
	}
	endpoint := "messages"
	if countTokens {
		endpoint = "count_tokens"
	}
	if errMatch := s.profile.CheckRequest(req.Header, body, endpoint); errMatch != nil {
		return s.reject(fmt.Sprintf("Claude OAuth safeguard rejected outbound request: %v", errMatch), "Claude OAuth safeguard rejected outbound request")
	}
	if errShape := s.checkBodyShape(body, countTokens); errShape != nil {
		return errShape
	}
	if !countTokens {
		userID := ojson.GetBytes(body, "metadata.user_id").String()
		if !helps.IsValidUserID(userID) || req.Header.Get("X-Claude-Code-Session-Id") != ojson.Get(userID, "session_id").String() {
			return s.reject("Claude OAuth safeguard rejected outbound session identity", "Claude OAuth safeguard rejected outbound session identity")
		}
	}
	return nil
}

func (s *claudeOAuthSafeguard) checkBodyShape(body []byte, countTokens bool) error {
	if !ojson.ValidBytes(body) || !ojson.ParseBytes(body).IsObject() ||
		ojson.GetBytes(body, "model").Type != ojson.String || !ojson.GetBytes(body, "messages").IsArray() {
		return s.reject("Claude OAuth safeguard rejected outbound body shape", "Claude OAuth safeguard rejected outbound body shape")
	}
	if !countTokens && ojson.GetBytes(body, "metadata.user_id").Type != ojson.String {
		return s.reject("Claude OAuth safeguard requires native session metadata", "Claude OAuth safeguard requires native session metadata")
	}
	return nil
}
