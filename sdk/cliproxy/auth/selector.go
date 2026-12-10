package auth

import (
	"context"
	"fmt"
	"hash/fnv"
	"maps"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/MoeForge/moego/regexp"
	log "github.com/sirupsen/logrus"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/credentialweight"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/routing"
	cliproxysession "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/session"
	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
)

// RoundRobinSelector provides a simple provider scoped round-robin selection strategy.
//
// Rotation continues from the identity of the previous pick rather than from a numeric
// index. Candidate slices shrink whenever a retry excludes already tried credentials or a
// credential enters cooldown, and indexing a monotonic counter into a shrinking slice
// silently re-seats the rotation, which starves some credentials and hammers others.
type RoundRobinSelector struct {
	mu         sync.Mutex
	lastPicked map[string]string
	maxKeys    int
}

// WeightedRoundRobinSelector provides smooth weighted round-robin selection.
type WeightedRoundRobinSelector struct {
	mu         sync.Mutex
	states     map[[32]byte]*weightedPoolState
	stateCount int
	maxKeys    int
	// largeStates holds one shared dynamic accumulator per (route, priority, transport)
	// bucket once a pool exceeds maxExactWeightedPoolMembers, preserving rotation credits
	// across transient retry exclusions and cooldowns.
	largeStates map[string]*weightedPoolState
	largeOrder  []string
}

// UnwrapWeightedRoundRobinSelector extracts the underlying *WeightedRoundRobinSelector
// from a bare selector or a SessionAffinitySelector wrapper.
func UnwrapWeightedRoundRobinSelector(selector Selector) *WeightedRoundRobinSelector {
	if weighted, ok := selector.(*WeightedRoundRobinSelector); ok {
		return weighted
	}
	if affinity, ok := selector.(*SessionAffinitySelector); ok && affinity != nil {
		if weighted, okFallback := affinity.fallback.(*WeightedRoundRobinSelector); okFallback {
			return weighted
		}
	}
	return nil
}

// GreedySoonestRecoverySelector distributes requests according to the cached
// recovery deadline and estimated remaining quota of each eligible credential.
// Earlier deadlines receive exponentially more share, scaled by the tier-adjusted
// quota remaining. The configured scheduling weight is added afterward.
//
// HalfLife controls how quickly a later deadline loses share. A zero value uses
// the 36-hour default. If any eligible credential has no cached recovery deadline,
// Pick falls back to round robin for that request.
type GreedySoonestRecoverySelector struct {
	mu       sync.Mutex
	states   map[string]*smoothWeightedState
	fallback *RoundRobinSelector
	maxKeys  int
	HalfLife time.Duration
}

// GSRSelector is a short alias for GreedySoonestRecoverySelector.
type GSRSelector = GreedySoonestRecoverySelector

// RequiresQuotaRecoveryObservation marks GSR as a recovery-aware selector so
// Manager can refresh missing provider quota observations before selection.
func (*GreedySoonestRecoverySelector) RequiresQuotaRecoveryObservation() bool { return true }

type smoothWeightedState struct {
	current map[string]int64
	weights map[string]int64
	peak    int
}

type weightedSelectorStateModelKey struct{}

func withWeightedSelectorStateModel(ctx context.Context, selector Selector, routeModel string) context.Context {
	if _, ok := selector.(*WeightedRoundRobinSelector); !ok || strings.TrimSpace(routeModel) == "" {
		return ctx
	}
	return context.WithValue(ctx, weightedSelectorStateModelKey{}, routeModel)
}

func weightedSelectorStateModel(ctx context.Context, availabilityModel string) string {
	if ctx != nil {
		if routeModel, ok := ctx.Value(weightedSelectorStateModelKey{}).(string); ok && strings.TrimSpace(routeModel) != "" {
			return routeModel
		}
	}
	return availabilityModel
}

// FillFirstSelector selects the first available credential (deterministic ordering).
// This "burns" one account before moving to the next, which can help stagger
// rolling-window subscription caps (e.g. chat message limits).
type FillFirstSelector struct{}

const (
	// A 36-hour half-life keeps multi-day windows meaningfully distinct while
	// still allowing later-recovering credentials to receive some traffic.
	defaultGreedySoonestRecoveryHalfLife = 36 * time.Hour
	greedySoonestRecoveryWeightScale     = int64(1_000_000)
)

type blockReason int

const (
	blockReasonNone blockReason = iota
	blockReasonCooldown
	blockReasonDisabled
	blockReasonOther
)

type modelCooldownError struct {
	model          string
	resetIn        time.Duration
	provider       string
	cause          error
	claudeCooldown bool
	claudeSignals  map[string]string
}

// NewModelCooldownError creates an error representing model-level cooldown.
func NewModelCooldownError(model, provider string, resetIn time.Duration) error {
	return newModelCooldownErrorWithCause(model, provider, resetIn, nil)
}

func newModelCooldownError(model, provider string, resetIn time.Duration) *modelCooldownError {
	return newModelCooldownErrorWithCause(model, provider, resetIn, nil)
}

func newModelCooldownErrorWithCause(model, provider string, resetIn time.Duration, cause error) *modelCooldownError {
	return newModelCooldownErrorForCandidates(model, provider, resetIn, cause, isClaudeCooldownProvider(provider), nil)
}

func newModelCooldownErrorForCandidates(model, provider string, resetIn time.Duration, cause error, claudeCooldown bool, claudeSignals map[string]string) *modelCooldownError {
	if resetIn < 0 {
		resetIn = 0
	}
	return &modelCooldownError{
		model:          model,
		provider:       provider,
		resetIn:        resetIn,
		cause:          cause,
		claudeCooldown: claudeCooldown,
		claudeSignals:  maps.Clone(claudeSignals),
	}
}

func isClaudeCooldownProvider(provider string) bool {
	return strings.EqualFold(strings.TrimSpace(provider), "claude")
}

func (e *modelCooldownError) IsModelCooldown() bool {
	return true
}

func (e *modelCooldownError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

func (e *modelCooldownError) Error() string {
	modelName := e.model
	if modelName == "" {
		modelName = "requested model"
	}
	message := fmt.Sprintf("All credentials for model %s are cooling down", modelName)
	if e.provider != "" {
		message = fmt.Sprintf("%s via provider %s", message, e.provider)
	}
	resetSeconds := int(math.Ceil(e.resetIn.Seconds()))
	if resetSeconds < 0 {
		resetSeconds = 0
	}
	displayDuration := e.resetIn
	if displayDuration > 0 && displayDuration < time.Second {
		displayDuration = time.Second
	} else {
		displayDuration = displayDuration.Round(time.Second)
	}
	errorBody := map[string]any{
		"code":          "model_cooldown",
		"message":       message,
		"model":         e.model,
		"reset_time":    displayDuration.String(),
		"reset_seconds": resetSeconds,
	}
	if e.provider != "" {
		errorBody["provider"] = e.provider
	}
	if e.cause != nil {
		if causeText := ExtractUpstreamErrorSummary(e.cause.Error()); causeText != "" {
			errorBody["last_upstream_error"] = causeText
			message += fmt.Sprintf(" (last error: %s)", causeText)
			errorBody["message"] = message
		}
	}
	payload := map[string]any{"error": errorBody}
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Sprintf(`{"error":{"code":"model_cooldown","message":"%s"}}`, message)
	}
	return string(data)
}

var (
	sanitizerSchemeAuthPattern             = regexp.MustCompile(`(?i)((?:[A-Za-z0-9.+_\-]+:)?//)(?:[^:\s/@]+:[^@\s]+|[^@\s/]+)@`)
	sanitizerQueryParamPattern             = regexp.MustCompile(`(?i)([?&][A-Za-z0-9_.-]*(?:key|token|secret|password|auth|sig|signature)=)[^&\s,\r\n;]+`)
	sanitizerCookiePattern                 = regexp.MustCompile(`(?i)\b(?:set-)?cookie\s*:[^\r\n]+`)
	sanitizerAuthHeaderPattern             = regexp.MustCompile(`(?i)\bauthorization\s*[:=]\s*[^\r\n]+`)
	sanitizerNaturalSecretPattern          = regexp.MustCompile(`(?i)\b([A-Za-z0-9_.-]*(?:api[ _-]?key|access[ _-]?token|client[ _-]?secret|private[ _-]?key|secret[ _-]?key|password|secret|token|credentials?|sessionid))\s*(?:(?:is|was|provided|used)?\s*[:= ]\s*|\s+is\s+|\s+was\s+|\s+provided\s+|\s+)(?:"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|(?:[^\r\n;,|]+?(?:\s+(?:and|with|for|via)\s+|[,;|]|\r|\n|$)|[^\r\n;,|]+))`)
	sanitizerKVPattern                     = regexp.MustCompile(`(?i)((?:'|")?(?:[A-Za-z0-9_.-]*(?:key|token|secret|password|credential|credentials|bearer|sessionid|auth|signature|sig))(?:'|")?\s*[=:]\s*)(?:"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|(?:[^\r\n;,|]+?(?:\s+(?:and|with|for|via)\s+|[,;|]|\r|\n|$)|[^\r\n;,|]+))`)
	sanitizerInvalidTokenPattern           = regexp.MustCompile(`(?i)\b(invalid|bad|expired|unknown)\s+(?:api\s+key|access\s+token|refresh\s+token|token|key|secret|password|credentials?|bearer)\s*(?:[:= ]\s*)?(?:"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|[^\s,\r\n;]+)`)
	sanitizerSKKeyPattern                  = regexp.MustCompile(`\b(?:sk-[A-Za-z0-9._~+/=-]{6,}|ghp_[A-Za-z0-9._~+/=-]{6,})\b`)
	sanitizerBearerPattern                 = regexp.MustCompile(`(?i)\b(?:bearer|basic)\s+[A-Za-z0-9._~+/=-]+`)
	sanitizerDoubleQuotedPathPattern       = regexp.MustCompile(`"/[^"\r\n]+"`)
	sanitizerSingleQuotedPathPattern       = regexp.MustCompile(`'/[^'\r\n]+'`)
	sanitizerBacktickQuotedPathPattern     = regexp.MustCompile("`/[^`\r\n]+`")
	sanitizerPathConnectorPattern          = regexp.MustCompile(`(?i)\s+(to|from|into|onto|for|via|with|and)\s+/`)
	sanitizerUnixPathBeforeColonPattern    = regexp.MustCompile(`(^|[\s\(\[\{<"';,=])(/(?:[^/\s\r\n"',;?#()<>{}\[\]]+(?:\s+[^/\s\r\n"',;?#()<>{}\[\]]+)*/)*[^/:\s\r\n"',;?#()<>{}\[\]]+(?:\s+[^/:\s\r\n"',;?#()<>{}\[\]]+)*):\s+[A-Za-z0-9]`)
	sanitizerUnixPathBeforeNextPathPattern = regexp.MustCompile(`(^|[\s\(\[\{<"';,=])(/(?:[^/\s\r\n"',;?#()<>{}\[\]]+(?:\s+[^/\s\r\n"',;?#()<>{}\[\]]+)*/)*[^/:\s\r\n"',;?#()<>{}\[\]]+(?::[^/\s\r\n"',;?#()<>{}\[\]]+|\s+[^/:\s\r\n"',;?#()<>{}\[\]]+)*)(\s+/)`)
	sanitizerUnixPathStandardPattern       = regexp.MustCompile(`(^|[\s\(\[\{<"';,=])(/(?:[^/\s\r\n"',;?#()<>{}\[\]]+(?:\s+[^/\s\r\n"',;?#()<>{}\[\]]+)*/)*[^/:\s\r\n"',;?#()<>{}\[\]]+(?::[^/:\s\r\n"',;?#()<>{}\[\]]+)?)`)
	sanitizerFileExtPathPattern            = regexp.MustCompile(`(^|[\s"'` + "`" + `(\[,;=])(/[^\s:\r\n"'` + "`" + `,;\])>]+(?:\s+[^\s:\r\n"'` + "`" + `,;\])>]+)*\.(?:json|yaml|yml|key|pem|txt|log|toml|conf|env|crt|cer))`)
	sanitizerWindowsPathPattern            = regexp.MustCompile(`(?i)\b[A-Za-z]:\\[^\r\n:,;'"<>]+`)
	sanitizerWindowsUNCPathPattern         = regexp.MustCompile(`\\\\[^\r\n:,;'"<>]+\\[^\r\n:,;'"<>]+`)
)

// ExtractUpstreamErrorSummary extracts and sanitizes a concise error summary from upstream error strings.
func ExtractUpstreamErrorSummary(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	jsonPart := raw
	if idx := strings.Index(raw, ": {"); idx != -1 && idx < 50 {
		jsonPart = strings.TrimSpace(raw[idx+2:])
	}
	if ojson.Valid(jsonPart) {
		parsed := ojson.Parse(jsonPart)
		var code, message string
		if errNode := parsed.Get("error"); errNode.Exists() {
			if errNode.IsObject() {
				code = strings.TrimSpace(errNode.Get("code").String())
				if code == "" {
					code = strings.TrimSpace(errNode.Get("type").String())
				}
				message = strings.TrimSpace(errNode.Get("message").String())
			} else if errNode.Type == ojson.String {
				message = strings.TrimSpace(errNode.String())
			}
		}
		if code == "" && message == "" {
			code = strings.TrimSpace(parsed.Get("code").String())
			if code == "" {
				code = strings.TrimSpace(parsed.Get("type").String())
			}
			message = strings.TrimSpace(parsed.Get("message").String())
		}
		var summary string
		if code != "" && message != "" {
			if strings.EqualFold(code, message) || strings.Contains(strings.ToLower(message), strings.ToLower(code)) {
				summary = message
			} else {
				summary = code + ": " + message
			}
		} else if message != "" {
			summary = message
		} else if code != "" {
			summary = code
		}
		if summary != "" {
			return SanitizeUpstreamErrorSummary(summary)
		}
	}
	return SanitizeUpstreamErrorSummary(raw)
}

func sanitizeUpstreamErrorSummaryNoTruncate(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	s = sanitizerSchemeAuthPattern.ReplaceAllString(s, "${1}[REDACTED_AUTH]@")
	s = sanitizerQueryParamPattern.ReplaceAllString(s, "${1}[REDACTED]")
	s = sanitizerDoubleQuotedPathPattern.ReplaceAllString(s, `"[REDACTED_PATH]"`)
	s = sanitizerSingleQuotedPathPattern.ReplaceAllString(s, `'[REDACTED_PATH]'`)
	s = sanitizerBacktickQuotedPathPattern.ReplaceAllString(s, "`[REDACTED_PATH]`")
	s = sanitizerWindowsPathPattern.ReplaceAllString(s, "[REDACTED_PATH]")
	s = sanitizerWindowsUNCPathPattern.ReplaceAllString(s, "[REDACTED_PATH]")

	// Handle connector-separated paths like "copy /tmp/a TO /tmp/b: denied"
	if loc := sanitizerPathConnectorPattern.FindStringSubmatchIndex(s); loc != nil {
		firstPart := s[:loc[0]]
		connRaw := s[loc[0] : loc[1]-1]
		secondPart := "/" + s[loc[1]:]
		return sanitizeUpstreamErrorSummaryNoTruncate(firstPart) + connRaw + sanitizeUpstreamErrorSummaryNoTruncate(secondPart)
	}

	// Handle path before colon error delimiter, finding the first known error or first colon
	var colonIdx = -1
	knownErrorPrefixes := []string{
		"permission denied", "no such file", "file not found", "access denied",
		"operation not permitted", "denied", "read-only", "is a directory",
		"not a directory", "cannot find", "no space", "connection refused",
		"timeout", "failed", "error", "not supported", "invalid argument",
	}
	for _, errWord := range knownErrorPrefixes {
		target := ": " + errWord
		if idx := strings.Index(strings.ToLower(s), target); idx != -1 {
			if colonIdx == -1 || idx < colonIdx {
				colonIdx = idx
			}
		}
	}
	if colonIdx == -1 {
		colonIdx = strings.Index(s, ": ")
	}

	if colonIdx != -1 {
		prefix := s[:colonIdx]
		suffix := s[colonIdx:]
		slashIdx := -1
		for i := 0; i < len(prefix); i++ {
			if prefix[i] == '/' {
				if i > 0 && prefix[i-1] == '/' {
					continue
				}
				if i >= 6 && (strings.HasSuffix(prefix[:i], "http:/") || strings.HasSuffix(prefix[:i], "https:/") || strings.HasSuffix(prefix[:i], "://")) {
					continue
				}
				if i == 0 || prefix[i-1] == ' ' || prefix[i-1] == '\t' || prefix[i-1] == '(' || prefix[i-1] == '[' || prefix[i-1] == '{' || prefix[i-1] == '<' || prefix[i-1] == '"' || prefix[i-1] == '\'' || prefix[i-1] == '`' || prefix[i-1] == '=' {
					slashIdx = i
					break
				}
			}
		}
		if slashIdx != -1 {
			lead := prefix[:slashIdx]
			pathPart := prefix[slashIdx:]
			trailPunct := ""
			for len(pathPart) > 0 && (pathPart[len(pathPart)-1] == ')' || pathPart[len(pathPart)-1] == ']' || pathPart[len(pathPart)-1] == '}' || pathPart[len(pathPart)-1] == '>') {
				trailPunct = string(pathPart[len(pathPart)-1]) + trailPunct
				pathPart = pathPart[:len(pathPart)-1]
			}
			if strings.Contains(pathPart, " /") {
				segments := strings.Split(pathPart, " /")
				for j := range segments {
					segments[j] = "[REDACTED_PATH]"
				}
				pathPart = strings.Join(segments, " ")
			} else {
				pathPart = "[REDACTED_PATH]"
			}
			s = lead + pathPart + trailPunct + suffix
		}
	}

	for i := 0; i < 3; i++ {
		prev := s
		s = sanitizerUnixPathStandardPattern.ReplaceAllString(s, "${1}[REDACTED_PATH]")
		if s == prev {
			break
		}
	}
	s = sanitizerFileExtPathPattern.ReplaceAllString(s, "${1}[REDACTED_PATH]")
	s = sanitizerCookiePattern.ReplaceAllString(s, "Cookie: [REDACTED]")
	s = sanitizerAuthHeaderPattern.ReplaceAllString(s, "Authorization: [REDACTED]")
	s = sanitizerSKKeyPattern.ReplaceAllString(s, "sk-[REDACTED]")
	s = sanitizerBearerPattern.ReplaceAllString(s, "Bearer [REDACTED]")
	s = sanitizerInvalidTokenPattern.ReplaceAllString(s, `${1} token [REDACTED]`)
	s = sanitizerNaturalSecretPattern.ReplaceAllString(s, `${1}: [REDACTED]`)
	s = sanitizerKVPattern.ReplaceAllString(s, `${1}[REDACTED]`)
	return s
}

// SanitizeUpstreamErrorSummary removes sensitive credentials, tokens, and paths, and bounds length.
func SanitizeUpstreamErrorSummary(s string) string {
	s = sanitizeUpstreamErrorSummaryNoTruncate(s)
	runes := []rune(s)
	if len(runes) > 256 {
		if len(runes) > 253 {
			return string(runes[:253]) + "..."
		}
		return string(runes) + "..."
	}
	return s
}

func (e *modelCooldownError) StatusCode() int {
	return http.StatusTooManyRequests
}

func (e *modelCooldownError) resetSeconds() int64 {
	if e == nil || e.resetIn <= 0 {
		return 0
	}
	seconds := int64(e.resetIn / time.Second)
	if e.resetIn%time.Second > 0 {
		seconds++
	}
	return seconds
}

// SafeResponseHeaders exposes only the locally trusted cooldown headers.
func (e *modelCooldownError) SafeResponseHeaders() http.Header {
	headers := make(http.Header)
	headers.Set("Content-Type", "application/json")
	headers.Set("Retry-After", strconv.FormatInt(e.resetSeconds(), 10))
	return headers
}

func (e *modelCooldownError) Headers() http.Header {
	headers := e.SafeResponseHeaders()
	if e != nil && e.claudeCooldown && e.resetIn > 0 {
		e.appendClaudeUnifiedHeaders(headers)
	}
	return headers
}

func (e *modelCooldownError) appendClaudeUnifiedHeaders(headers http.Header) {
	resetSeconds := e.resetSeconds()
	if resetSeconds <= 0 {
		return
	}
	resetAt := time.Now().Unix() + resetSeconds
	resetStr := strconv.FormatInt(resetAt, 10)

	if hasRejectedClaudeUnifiedSignals(e.claudeSignals) {
		for key, value := range e.claudeSignals {
			if strings.HasPrefix(strings.ToLower(strings.TrimSpace(key)), "anthropic-ratelimit-unified-") {
				headers.Set(key, value)
			}
		}
		headers.Set("Anthropic-Ratelimit-Unified-Status", "rejected")
		headers.Set("Anthropic-Ratelimit-Unified-Reset", resetStr)

		rejWindows := rejectedClaudeUnifiedWindows(headers)
		claim := strings.ToLower(strings.TrimSpace(headers.Get("Anthropic-Ratelimit-Unified-Representative-Claim")))
		if len(rejWindows) == 0 && claim == "" && isClaudeOverageOnlyHeaders(headers) {
			claim = "overage"
			headers.Set("Anthropic-Ratelimit-Unified-Representative-Claim", claim)
		}
		if len(rejWindows) == 0 && claim != "overage" {
			fallbackWindow := fallbackClaudeWindowForClaim(headers, claim, e.resetIn)
			if fallbackWindow != "" {
				statusHeader := claudeUnifiedWindowHeader(fallbackWindow, "Status")
				if strings.TrimSpace(headers.Get(statusHeader)) == "" {
					headers.Set(statusHeader, "rejected")
					rejWindows = append(rejWindows, fallbackWindow)
				}
			}
		}

		if len(rejWindows) == 1 {
			headers.Set(claudeUnifiedWindowHeader(rejWindows[0], "Reset"), resetStr)
		} else if len(rejWindows) > 1 {
			latestHeader := ""
			var latestEpoch int64
			for _, window := range rejWindows {
				resetHeader := claudeUnifiedWindowHeader(window, "Reset")
				raw := strings.TrimSpace(headers.Get(resetHeader))
				if raw == "" {
					headers.Set(resetHeader, resetStr)
					continue
				}
				if parsed, errParse := strconv.ParseInt(raw, 10, 64); errParse == nil && (latestHeader == "" || parsed >= latestEpoch) {
					latestHeader = resetHeader
					latestEpoch = parsed
				}
			}
			if latestHeader != "" {
				headers.Set(latestHeader, resetStr)
			}
		}

		if claim == "" {
			if inferred := inferClaudeRepresentativeClaim(headers, rejWindows, e.resetIn); inferred != "" {
				headers.Set("Anthropic-Ratelimit-Unified-Representative-Claim", inferred)
			}
		}
		if strings.TrimSpace(headers.Get("Anthropic-Ratelimit-Unified-Overage-Status")) == "" {
			headers.Set("Anthropic-Ratelimit-Unified-Overage-Status", "rejected")
		}
		return
	}

	claim := "five_hour"
	if e.resetIn > 5*time.Hour {
		claim = "seven_day"
	}
	headers.Set("Anthropic-Ratelimit-Unified-Status", "rejected")
	headers.Set("Anthropic-Ratelimit-Unified-Reset", resetStr)
	headers.Set("Anthropic-Ratelimit-Unified-Representative-Claim", claim)
	headers.Set("Anthropic-Ratelimit-Unified-Overage-Status", "rejected")
	if claim == "five_hour" {
		headers.Set("Anthropic-Ratelimit-Unified-5h-Status", "rejected")
		headers.Set("Anthropic-Ratelimit-Unified-5h-Reset", resetStr)
	} else {
		headers.Set("Anthropic-Ratelimit-Unified-7d-Status", "rejected")
		headers.Set("Anthropic-Ratelimit-Unified-7d-Reset", resetStr)
	}
}

func claudeUnifiedWindowName(headerKey string) (string, bool) {
	lower := strings.ToLower(strings.TrimSpace(headerKey))
	rest, hasPrefix := strings.CutPrefix(lower, "anthropic-ratelimit-unified-")
	if !hasPrefix {
		return "", false
	}
	window, hasSuffix := strings.CutSuffix(rest, "-status")
	if !hasSuffix || window == "" || window == "overage" {
		return "", false
	}
	return window, true
}

func claudeUnifiedWindowHeader(window, field string) string {
	return http.CanonicalHeaderKey("Anthropic-Ratelimit-Unified-" + window + "-" + field)
}

func rejectedClaudeUnifiedWindows(headers http.Header) []string {
	var windows []string
	for key := range headers {
		window, ok := claudeUnifiedWindowName(key)
		if ok && strings.EqualFold(strings.TrimSpace(headers.Get(key)), "rejected") {
			windows = append(windows, window)
		}
	}
	sort.Strings(windows)
	return windows
}

func isAllowedClaudeWindowStatus(status string) bool {
	lower := strings.ToLower(strings.TrimSpace(status))
	return lower == "allowed" || lower == "allowed_warning"
}

func isClaudeUtilizationBelowCap(raw string) bool {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return false
	}
	u, errParse := strconv.ParseFloat(raw, 64)
	if errParse != nil || math.IsNaN(u) || math.IsInf(u, 0) {
		return false
	}
	return u >= 0 && u < 1.0
}

func isClaudeOverageOnlyHeaders(headers http.Header) bool {
	overageRejected := strings.EqualFold(strings.TrimSpace(headers.Get("Anthropic-Ratelimit-Unified-Overage-Status")), "rejected") ||
		strings.TrimSpace(headers.Get("Anthropic-Ratelimit-Unified-Overage-Disabled-Reason")) != ""
	if !overageRejected {
		return false
	}
	status5h := strings.TrimSpace(headers.Get("Anthropic-Ratelimit-Unified-5h-Status"))
	status7d := strings.TrimSpace(headers.Get("Anthropic-Ratelimit-Unified-7d-Status"))
	allowed5h := isAllowedClaudeWindowStatus(status5h)
	allowed7d := isAllowedClaudeWindowStatus(status7d)
	if allowed5h && allowed7d {
		return true
	}
	if allowed7d && status5h == "" {
		util5h := strings.TrimSpace(headers.Get("Anthropic-Ratelimit-Unified-5h-Utilization"))
		if util5h == "" || isClaudeUtilizationBelowCap(util5h) {
			return true
		}
	}
	if allowed5h && status7d == "" && isClaudeUtilizationBelowCap(headers.Get("Anthropic-Ratelimit-Unified-7d-Utilization")) {
		return true
	}
	return false
}

func fallbackClaudeWindowForClaim(headers http.Header, claim string, resetIn time.Duration) string {
	switch {
	case claim == "seven_day_overage_included":
		return "7d_oi"
	case strings.HasPrefix(claim, "seven_day_"):
		if suffix := strings.TrimPrefix(claim, "seven_day_"); suffix != "" {
			return "7d_" + suffix
		}
	case claim == "seven_day":
		return "7d"
	case claim == "five_hour":
		return "5h"
	case claim == "":
		allowed5h := isAllowedClaudeWindowStatus(headers.Get("Anthropic-Ratelimit-Unified-5h-Status"))
		allowed7d := isAllowedClaudeWindowStatus(headers.Get("Anthropic-Ratelimit-Unified-7d-Status"))
		switch {
		case allowed5h && allowed7d:
			return ""
		case allowed5h:
			return "7d"
		case allowed7d:
			return "5h"
		case resetIn > 5*time.Hour:
			return "7d"
		default:
			return "5h"
		}
	}
	return ""
}

func inferClaudeRepresentativeClaim(headers http.Header, windows []string, resetIn time.Duration) string {
	has5h := false
	has7d := false
	has7dOI := false
	modelFamily7d := ""
	otherWindow := ""
	for _, window := range windows {
		switch {
		case window == "7d_oi":
			has7dOI = true
		case strings.HasPrefix(window, "7d_"):
			if modelFamily7d == "" {
				modelFamily7d = "seven_day_" + strings.TrimPrefix(window, "7d_")
			}
		case window == "7d":
			has7d = true
		case window == "5h":
			has5h = true
		default:
			if otherWindow == "" {
				otherWindow = window
			}
		}
	}
	switch {
	case has7dOI:
		return "seven_day_overage_included"
	case modelFamily7d != "":
		return modelFamily7d
	case has7d:
		return "seven_day"
	case has5h:
		return "five_hour"
	case otherWindow != "":
		return otherWindow
	}
	if strings.EqualFold(strings.TrimSpace(headers.Get("Anthropic-Ratelimit-Unified-Overage-Status")), "rejected") ||
		strings.TrimSpace(headers.Get("Anthropic-Ratelimit-Unified-Overage-Disabled-Reason")) != "" {
		return "overage"
	}
	allowed5h := isAllowedClaudeWindowStatus(headers.Get("Anthropic-Ratelimit-Unified-5h-Status"))
	allowed7d := isAllowedClaudeWindowStatus(headers.Get("Anthropic-Ratelimit-Unified-7d-Status"))
	switch {
	case allowed5h && allowed7d:
		return ""
	case allowed5h:
		return "seven_day"
	case allowed7d:
		return "five_hour"
	case resetIn > 5*time.Hour:
		return "seven_day"
	default:
		return "five_hour"
	}
}

func hasRejectedClaudeUnifiedSignals(signals map[string]string) bool {
	if len(signals) == 0 {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(signals["Anthropic-Ratelimit-Unified-Status"]), "rejected") {
		return true
	}
	for key, val := range signals {
		if _, ok := claudeUnifiedWindowName(key); ok && strings.EqualFold(strings.TrimSpace(val), "rejected") {
			return true
		}
	}
	return false
}

func claudeSignalsFromEvaluatedQuota(q QuotaState) (bool, map[string]string) {
	if hasRejectedClaudeUnifiedSignals(q.cooldownSignals) {
		return true, maps.Clone(q.cooldownSignals)
	}
	if q.cooldownEvaluated {
		return false, nil
	}
	if hasRejectedClaudeUnifiedSignals(q.Signals) {
		return true, maps.Clone(q.Signals)
	}
	return false, nil
}

func claudeUnifiedCooldownForAuth(auth *Auth, model string, now time.Time) (bool, map[string]string) {
	if auth == nil || executorKeyFromAuth(auth) != "claude" {
		return false, nil
	}
	if auth.Quota.Exceeded && auth.Quota.Reason == "credential_quota" && auth.Quota.NextRecoverAt.After(now) {
		state := existingModelState(auth, model)
		if state != nil && state.NextRetryAfter.After(auth.Quota.NextRecoverAt) {
			if shadow := state.credentialQuotaShadow; shadow != nil {
				if !shadow.Quota.Exceeded || !shadow.Quota.NextRecoverAt.After(now) || shadow.NextRetryAfter.After(shadow.Quota.NextRecoverAt) {
					return false, nil
				}
				if strings.EqualFold(strings.TrimSpace(shadow.Quota.Reason), "cloudflare challenge") {
					return false, nil
				}
				return claudeSignalsFromEvaluatedQuota(shadow.Quota)
			}
			return false, nil
		}
		if ok, signals := claudeSignalsFromEvaluatedQuota(auth.Quota); ok {
			return true, signals
		}
		if state != nil && !state.Quota.NextRecoverAt.Before(auth.Quota.NextRecoverAt) {
			if ok, signals := claudeSignalsFromEvaluatedQuota(state.Quota); ok {
				return true, signals
			}
		}
		return true, nil
	}
	if len(auth.ModelStates) > 0 {
		if model == "" {
			if !auth.Unavailable {
				return false, nil
			}
			keys := make([]string, 0, len(auth.ModelStates))
			for key := range auth.ModelStates {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			var earliestRecover time.Time
			var earliestSignals map[string]string
			found := false
			for _, key := range keys {
				st := auth.ModelStates[key]
				if st != nil && (st.credentialQuotaPropagated || st.Quota.Reason == "credential_quota") {
					st = st.credentialQuotaShadow
				}
				if st == nil || !st.Quota.Exceeded || !st.Quota.NextRecoverAt.After(now) || st.NextRetryAfter.After(st.Quota.NextRecoverAt) {
					return false, nil
				}
				if strings.EqualFold(strings.TrimSpace(st.Quota.Reason), "cloudflare challenge") {
					return false, nil
				}
				okSt, sig := claudeSignalsFromEvaluatedQuota(st.Quota)
				if !okSt {
					return false, nil
				}
				if !found || st.Quota.NextRecoverAt.Before(earliestRecover) {
					found = true
					earliestRecover = st.Quota.NextRecoverAt
					earliestSignals = sig
				}
			}
			return found, earliestSignals
		}
		state := existingModelState(auth, model)
		if state != nil && (state.credentialQuotaPropagated || state.Quota.Reason == "credential_quota") {
			state = state.credentialQuotaShadow
		}
		if state == nil || !state.Quota.Exceeded || !state.Quota.NextRecoverAt.After(now) || state.NextRetryAfter.After(state.Quota.NextRecoverAt) {
			return false, nil
		}
		if strings.EqualFold(strings.TrimSpace(state.Quota.Reason), "cloudflare challenge") {
			return false, nil
		}
		return claudeSignalsFromEvaluatedQuota(state.Quota)
	}
	if !auth.Quota.Exceeded || !auth.Quota.NextRecoverAt.After(now) || auth.NextRetryAfter.After(auth.Quota.NextRecoverAt) {
		return false, nil
	}
	if strings.EqualFold(strings.TrimSpace(auth.Quota.Reason), "cloudflare challenge") {
		return false, nil
	}
	return claudeSignalsFromEvaluatedQuota(auth.Quota)
}

func claudeCooldownMetadataForAuths(ctx context.Context, auths []*Auth, modelForAuth func(*Auth) string, now time.Time, clientHeaders ...http.Header) (bool, map[string]string) {
	if len(auths) == 0 {
		return false, nil
	}
	var earliestAuth *Auth
	var earliestSignals map[string]string
	var earliestNext time.Time
	for _, candidate := range auths {
		checkModel := ""
		if modelForAuth != nil {
			checkModel = modelForAuth(candidate)
		}
		okClaude, signals := claudeUnifiedCooldownForAuth(candidate, checkModel, now)
		if !okClaude {
			return false, nil
		}
		blocked, reason, next := isAuthBlockedForModelForRequest(ctx, candidate, checkModel, now, clientHeaders...)
		if blocked && reason == blockReasonCooldown && next.After(now) {
			if earliestAuth == nil || next.Before(earliestNext) || (next.Equal(earliestNext) && candidate.ID < earliestAuth.ID) {
				earliestAuth = candidate
				earliestSignals = signals
				earliestNext = next
			}
		}
	}
	if earliestAuth == nil {
		return false, nil
	}
	return true, earliestSignals
}

func authPriority(auth *Auth) int {
	if auth == nil || auth.Attributes == nil {
		return 0
	}
	raw := strings.TrimSpace(auth.Attributes["priority"])
	if raw == "" {
		return 0
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil {
		return 0
	}
	return parsed
}

func authWeight(auth *Auth) int64 {
	if auth == nil {
		return credentialweight.Default
	}
	if rawWeight, ok := auth.Attributes[AttributeWeight]; ok && strings.TrimSpace(rawWeight) != "" {
		weight, errParse := credentialweight.ParseString(rawWeight)
		if errParse != nil {
			return 0
		}
		return weight
	}
	if rawWeight, ok := auth.Metadata[AttributeWeight]; ok {
		weight, errParse := credentialweight.ParseValue(rawWeight)
		if errParse != nil {
			return 0
		}
		return weight
	}
	return credentialweight.Default
}

func canonicalModelKey(model string) string {
	model = strings.TrimSpace(model)
	if model == "" {
		return ""
	}
	parsed := thinking.ParseSuffix(model)
	modelName := strings.TrimSpace(parsed.ModelName)
	if modelName == "" {
		return model
	}
	return modelName
}

func canonicalModelLookupKey(model string) string {
	return strings.ToLower(canonicalModelKey(model))
}

func sameCanonicalModelKey(left, right string) bool {
	leftKey := canonicalModelLookupKey(left)
	if leftKey == "" {
		return false
	}
	return leftKey == canonicalModelLookupKey(right)
}

func authWebsocketsEnabled(auth *Auth) bool {
	if auth == nil {
		return false
	}
	if len(auth.Attributes) > 0 {
		if raw := strings.TrimSpace(auth.Attributes["websockets"]); raw != "" {
			parsed, errParse := strconv.ParseBool(raw)
			if errParse == nil {
				return parsed
			}
		}
	}
	if len(auth.Metadata) == 0 {
		return false
	}
	raw, ok := auth.Metadata["websockets"]
	if !ok || raw == nil {
		return false
	}
	switch v := raw.(type) {
	case bool:
		return v
	case string:
		parsed, errParse := strconv.ParseBool(strings.TrimSpace(v))
		if errParse == nil {
			return parsed
		}
	default:
	}
	return false
}

func preferCodexWebsocketAuths(ctx context.Context, provider string, available []*Auth) []*Auth {
	if !strings.EqualFold(strings.TrimSpace(provider), "codex") {
		return available
	}
	return preferWebsocketAuths(ctx, provider, available)
}

func preferWebsocketAuths(ctx context.Context, provider string, available []*Auth) []*Auth {
	if len(available) == 0 {
		return available
	}
	if !cliproxyexecutor.DownstreamWebsocket(ctx) {
		return available
	}
	if !providerPrefersWebsocketTransport(provider) {
		return available
	}

	wsEnabled := make([]*Auth, 0, len(available))
	for i := 0; i < len(available); i++ {
		candidate := available[i]
		if authWebsocketsEnabled(candidate) {
			wsEnabled = append(wsEnabled, candidate)
		}
	}
	if len(wsEnabled) > 0 {
		return wsEnabled
	}
	return available
}

func collectAvailableByPriority(auths []*Auth, model string, now time.Time) (available map[int][]*Auth, cooldownCount int, earliest time.Time) {
	return collectAvailableByPriorityForRequest(nil, auths, model, now)
}

func collectAvailableByPriorityForRequest(ctx context.Context, auths []*Auth, model string, now time.Time, clientHeaders ...http.Header) (available map[int][]*Auth, cooldownCount int, earliest time.Time) {
	available = make(map[int][]*Auth)
	for i := 0; i < len(auths); i++ {
		candidate := auths[i]
		blocked, reason, next := isAuthBlockedForModelForRequest(ctx, candidate, model, now, clientHeaders...)
		if !blocked {
			priority := authPriority(candidate)
			available[priority] = append(available[priority], candidate)
			continue
		}
		if reason == blockReasonCooldown {
			cooldownCount++
		}
		if reason != blockReasonDisabled && next.After(now) && (earliest.IsZero() || next.Before(earliest)) {
			earliest = next
		}
	}
	return available, cooldownCount, earliest
}

func getAvailableAuths(auths []*Auth, provider, model string, now time.Time) ([]*Auth, error) {
	return getAvailableAuthsWithPriorityMode(auths, provider, model, now, false)
}

type prevalidatedAuthCandidatesKey struct{}

func getSelectorAvailableAuths(ctx context.Context, auths []*Auth, provider, model string, now time.Time) ([]*Auth, error) {
	return getSelectorAvailableAuthsWithPriorityMode(ctx, auths, provider, model, now, false)
}

func getSelectorAvailableAuthsAcrossPriorities(ctx context.Context, auths []*Auth, provider, model string, now time.Time) ([]*Auth, error) {
	return getSelectorAvailableAuthsWithPriorityMode(ctx, auths, provider, model, now, true)
}

func getSelectorAvailableAuthsWithPriorityMode(ctx context.Context, auths []*Auth, provider, model string, now time.Time, allPriorities bool) ([]*Auth, error) {
	if ctx != nil {
		if validated, _ := ctx.Value(prevalidatedAuthCandidatesKey{}).(bool); validated && len(auths) > 0 {
			// The manager already resolved each credential's upstream model and supplied
			// ID-sorted candidates. Rechecking the alias or an empty model would apply
			// unrelated cooldowns. Affinity bindings may span all priority tiers, but
			// fallback selection must still use the highest available tier.
			if !allPriorities {
				return highestPriorityAuths(auths), nil
			}
			return auths, nil
		}
	}
	return getAvailableAuthsWithPriorityModeForRequest(ctx, auths, provider, model, now, allPriorities)
}

func getAvailableAuthsAcrossPriorities(auths []*Auth, provider, model string, now time.Time) ([]*Auth, error) {
	return getAvailableAuthsWithPriorityMode(auths, provider, model, now, true)
}

func getAvailableAuthsWithPriorityMode(auths []*Auth, provider, model string, now time.Time, allPriorities bool) ([]*Auth, error) {
	return getAvailableAuthsWithPriorityModeForRequest(nil, auths, provider, model, now, allPriorities)
}

func getAvailableAuthsWithPriorityModeForRequest(ctx context.Context, auths []*Auth, provider, model string, now time.Time, allPriorities bool, clientHeaders ...http.Header) ([]*Auth, error) {
	if len(auths) == 0 {
		return nil, &Error{Code: "auth_not_found", Message: "no auth candidates"}
	}

	availableByPriority, cooldownCount, earliest := collectAvailableByPriorityForRequest(ctx, auths, model, now, clientHeaders...)
	if len(availableByPriority) == 0 {
		if cooldownCount == len(auths) && !earliest.IsZero() {
			providerForError := provider
			if providerForError == "mixed" {
				providerForError = ""
			}
			resetIn := earliest.Sub(now)
			if resetIn < 0 {
				resetIn = 0
			}
			claudeCooldown, claudeSignals := claudeCooldownMetadataForAuths(ctx, auths, func(*Auth) string {
				return model
			}, now, clientHeaders...)
			return nil, newModelCooldownErrorForCandidates(model, providerForError, resetIn, nil, claudeCooldown, claudeSignals)
		}
		return nil, newAuthUnavailableError(earliest, now)
	}

	return availableAuthsFromPriorityBuckets(availableByPriority, allPriorities), nil
}

// availableAuthsFromPriorityBuckets flattens availability buckets into a stable, ID-sorted slice.
// When allPriorities is false only the highest available priority tier is returned.
// When allPriorities is true every tier is merged, so the result carries no priority ordering:
// use it for membership checks or feed it to highestPriorityAuths, never as a priority-ordered
// selection order.
func availableAuthsFromPriorityBuckets(availableByPriority map[int][]*Auth, allPriorities bool) []*Auth {
	var candidates []*Auth
	if allPriorities {
		total := 0
		for _, bucket := range availableByPriority {
			total += len(bucket)
		}
		candidates = make([]*Auth, 0, total)
		for _, bucket := range availableByPriority {
			candidates = append(candidates, bucket...)
		}
	} else {
		bestPriority := 0
		found := false
		for priority := range availableByPriority {
			if !found || priority > bestPriority {
				bestPriority = priority
				found = true
			}
		}
		bucket := availableByPriority[bestPriority]
		candidates = make([]*Auth, 0, len(bucket))
		candidates = append(candidates, bucket...)
	}
	if len(candidates) > 1 {
		sort.Slice(candidates, func(i, j int) bool { return candidates[i].ID < candidates[j].ID })
	}
	return candidates
}

// highestPriorityAuths narrows an availability slice to its highest priority tier while
// preserving the input order. The input slice is returned unchanged when every candidate
// already shares the highest priority, so the common single-tier case allocates nothing.
func highestPriorityAuths(auths []*Auth) []*Auth {
	if len(auths) <= 1 {
		return auths
	}
	bestPriority := 0
	bestCount := 0
	for _, auth := range auths {
		priority := authPriority(auth)
		switch {
		case bestCount == 0 || priority > bestPriority:
			bestPriority = priority
			bestCount = 1
		case priority == bestPriority:
			bestCount++
		}
	}
	if bestCount == len(auths) {
		return auths
	}
	highest := make([]*Auth, 0, bestCount)
	for _, auth := range auths {
		if authPriority(auth) == bestPriority {
			highest = append(highest, auth)
		}
	}
	return highest
}

// Pick selects the next available auth for the provider in a round-robin manner.
func (s *RoundRobinSelector) Pick(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth) (*Auth, error) {
	_ = opts
	now := time.Now()
	available, err := getSelectorAvailableAuths(ctx, auths, provider, model, now)
	if err != nil {
		return nil, err
	}
	available = preferCodexWebsocketAuths(ctx, provider, available)
	key := ruleStrategyKey(ctx, provider+":"+canonicalModelLookupKey(model))
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastPicked == nil {
		s.lastPicked = make(map[string]string)
	}
	limit := s.maxKeys
	if limit <= 0 {
		limit = 4096
	}

	s.ensureRotationKey(key, limit)
	picked := available[successorIndex(available, s.lastPicked[key])]
	captureStrategyPick(ctx, routing.StrategyRoundRobin, available, model, 0, s.lastPicked[key], nil, picked)
	s.lastPicked[key] = picked.ID
	return picked, nil
}

// successorIndex returns the index of the first candidate ordered after lastID, wrapping to
// the start of the ring. Candidates arrive sorted by ID, so this resumes the rotation at the
// credential that follows the previous pick even when candidates were filtered out in
// between. An empty lastID starts at the head.
func successorIndex(available []*Auth, lastID string) int {
	if lastID == "" {
		return 0
	}
	index := sort.Search(len(available), func(i int) bool { return available[i].ID > lastID })
	if index >= len(available) {
		return 0
	}
	return index
}

// ensureRotationKey ensures the rotation map has capacity for the given key.
// Must be called with s.mu held.
func (s *RoundRobinSelector) ensureRotationKey(key string, limit int) {
	if _, ok := s.lastPicked[key]; !ok && len(s.lastPicked) >= limit {
		s.lastPicked = make(map[string]string)
	}
}

func positiveWeightAuths(auths []*Auth) []*Auth {
	weightedCandidates := make([]*Auth, 0, len(auths))
	for _, auth := range auths {
		if authWeight(auth) > 0 {
			weightedCandidates = append(weightedCandidates, auth)
		}
	}
	return weightedCandidates
}

// Pick selects the next available auth using smooth weighted round-robin.
func (s *WeightedRoundRobinSelector) Pick(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth) (*Auth, error) {
	picked, reservation, errPick := s.reserveForRequest(ctx, provider, model, opts, auths, nil)
	if errPick != nil {
		return nil, errPick
	}
	reservation.finish(true)
	return picked, nil
}

// Pick selects an eligible auth using an exponential-decay share derived from
// each auth's cached recovery deadline. The candidate list has already gone
// through the normal availability and priority filtering before weights are
// calculated.
func (s *GreedySoonestRecoverySelector) Pick(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth) (*Auth, error) {
	_ = opts
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	now := time.Now()
	available, errAvailable := getSelectorAvailableAuths(ctx, auths, provider, model, now)
	if errAvailable != nil {
		return nil, errAvailable
	}
	available = preferCodexWebsocketAuths(ctx, provider, available)

	factors := routingGSRFactors(ctx, len(available))
	weighted, weights, errWeights := greedySoonestRecoveryWeightsWithFactors(available, provider, model, now, s.recoveryHalfLife(), factors)
	if errWeights != nil {
		info := quotaRecoveryFallbackInfoForAuths(available, provider, model)
		if prepared, ok := quotaRecoveryFallbackInfoFromContext(ctx); ok {
			info.refreshTried = prepared.refreshTried
			info.refreshError = prepared.refreshError
			if prepared.reason != "" {
				info.reason = prepared.reason
			}
		}
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		logQuotaRecoveryFallback(ctx, info)
		picked, err := s.fallbackRoundRobin().Pick(ctx, provider, model, opts, available)
		markStrategyFallback(ctx, s.recoveryHalfLife())
		return picked, err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	key := ruleStrategyKey(ctx, strings.ToLower(strings.TrimSpace(provider))+":"+canonicalModelKey(model))

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.states == nil {
		s.states = make(map[string]*smoothWeightedState)
	}
	limit := s.maxKeys
	if limit <= 0 {
		limit = 4096
	}
	if _, ok := s.states[key]; !ok && len(s.states) >= limit {
		s.states = make(map[string]*smoothWeightedState)
	}
	state := s.states[key]
	if state == nil {
		state = &smoothWeightedState{}
		s.states[key] = state
	}
	state.prepare(weights)
	captureStrategyPick(ctx, routing.StrategyGreedySoonestRecovery, weighted, model, s.recoveryHalfLife(), "", state, nil, factors)
	picked := pickSmoothWeightedAuthWithWeights(weighted, weights, state.current)
	if picked == nil {
		return nil, greedySoonestRecoveryTimestampError(provider, model)
	}
	return picked, nil
}

func (s *GreedySoonestRecoverySelector) fallbackRoundRobin() *RoundRobinSelector {
	if s == nil {
		return &RoundRobinSelector{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fallback == nil {
		s.fallback = &RoundRobinSelector{}
	}
	return s.fallback
}

func (s *GreedySoonestRecoverySelector) recoveryHalfLife() time.Duration {
	if s != nil && s.HalfLife > 0 {
		return s.HalfLife
	}
	return defaultGreedySoonestRecoveryHalfLife
}

type quotaRecoveryFallbackContextKey struct{}

type quotaRecoveryFallbackInfo struct {
	provider     string
	model        string
	reason       string
	eligible     int
	usable       int
	missing      int
	refreshTried int
	refreshError int
}

func withQuotaRecoveryFallbackInfo(ctx context.Context, info quotaRecoveryFallbackInfo) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, quotaRecoveryFallbackContextKey{}, info)
}

func quotaRecoveryFallbackInfoFromContext(ctx context.Context) (quotaRecoveryFallbackInfo, bool) {
	if ctx == nil {
		return quotaRecoveryFallbackInfo{}, false
	}
	info, ok := ctx.Value(quotaRecoveryFallbackContextKey{}).(quotaRecoveryFallbackInfo)
	return info, ok
}

func quotaRecoveryFallbackInfoForAuths(auths []*Auth, provider, model string) quotaRecoveryFallbackInfo {
	info := quotaRecoveryFallbackInfo{provider: strings.TrimSpace(provider), model: model, reason: "missing_or_unusable_recovery_data"}
	providers := make(map[string]struct{})
	for _, auth := range auths {
		if auth == nil {
			continue
		}
		info.eligible++
		if !RecoveryTimestampForAuth(auth, model).IsZero() {
			info.usable++
		}
		if authProvider := QuotaRecoveryProviderForAuth(auth); authProvider != "" {
			providers[authProvider] = struct{}{}
		}
	}
	info.missing = info.eligible - info.usable
	if info.provider == "" || info.provider == "mixed" {
		if len(providers) == 1 {
			for authProvider := range providers {
				info.provider = authProvider
			}
		} else if len(providers) > 1 {
			info.provider = "mixed"
		}
	}
	return info
}

func logQuotaRecoveryFallback(ctx context.Context, info quotaRecoveryFallbackInfo) {
	if info.reason == "" {
		info.reason = "missing_or_unusable_recovery_data"
	}
	selectorLogEntry(ctx).WithFields(log.Fields{
		"provider":                info.provider,
		"model":                   info.model,
		"strategy":                "round-robin",
		"reason":                  info.reason,
		"eligible_count":          info.eligible,
		"usable_count":            info.usable,
		"missing_count":           info.missing,
		"refresh_attempted_count": info.refreshTried,
		"refresh_failed_count":    info.refreshError,
	}).Warn("GSR recovery data incomplete; using round-robin fallback")
}

// AuthRecoveryTimestamp returns the best cached recovery deadline available
// for auth. It is intended for routing integrations that need to inspect the
// same timestamp used by GreedySoonestRecoverySelector.
func AuthRecoveryTimestamp(auth *Auth, provider, model string) (time.Time, bool) {
	return authRecoveryTimestampAt(auth, provider, model, time.Now())
}

func authRecoveryTimestampAt(auth *Auth, provider, model string, now time.Time) (time.Time, bool) {
	deadline, _, ok := authRecoveryTimestampWithSourceAt(auth, provider, model, now)
	return deadline, ok
}

func authRecoveryTimestampWithSourceAt(auth *Auth, provider, model string, now time.Time) (time.Time, string, bool) {
	if auth == nil {
		return time.Time{}, "", false
	}
	providerIdentity := QuotaRecoveryProviderForAuth(auth)
	providerSignalAllowed := providerIdentity != ""
	if providerSignalAllowed {
		provider = providerIdentity
	} else if strings.TrimSpace(auth.Attributes["usage_probe"]) != "" || strings.EqualFold(strings.TrimSpace(provider), "mixed") {
		provider = ""
	}
	var deadline time.Time
	var source string
	addEarliest := func(candidate time.Time, input string) {
		if candidate.After(now) && (deadline.IsZero() || candidate.Before(deadline)) {
			deadline = candidate
			source = input
		}
	}
	addEarliest(auth.NextRetryAfter, "retry_after")
	addEarliest(auth.Quota.NextRecoverAt, "quota_recover_at")
	if model != "" {
		modelKey := canonicalModelKey(model)
		for stateModel, state := range auth.ModelStates {
			if state == nil || canonicalModelKey(stateModel) != modelKey {
				continue
			}
			addEarliest(state.NextRetryAfter, "model_retry_after")
			addEarliest(state.Quota.NextRecoverAt, "model_quota_recover_at")
		}
	}
	if providerSignalAllowed {
		if reset, signal := providerSignalRecoveryTimestampWithSource(auth, provider, model, now); !reset.IsZero() {
			addEarliest(reset, "signal:"+signal)
		}
		manual := auth.Quota.ManualReset
		modelKey := strings.ToLower(canonicalModelKey(model))
		if manual.Provider == provider && !manual.ObservedAt.IsZero() && !manual.ObservedAt.After(now) {
			switch provider {
			case "codex":
				if modelKey != "codex-auto-review" && !strings.HasSuffix(modelKey, "-spark") {
					addEarliest(manual.ExpiresAt, "manual_reset")
				}
			case "claude":
				if !strings.Contains(modelKey, "fable") {
					addEarliest(manual.ExpiresAt, "manual_reset")
				}
			}
		}
	}
	return deadline, source, !deadline.IsZero()
}

func providerSignalRecoveryTimestamp(auth *Auth, provider, model string, now time.Time) time.Time {
	deadline, _ := providerSignalRecoveryTimestampWithSource(auth, provider, model, now)
	return deadline
}

func providerSignalRecoveryTimestampWithSource(auth *Auth, provider, model string, now time.Time) (time.Time, string) {
	if auth == nil || len(auth.Quota.Signals) == 0 {
		return time.Time{}, ""
	}
	provider = strings.ToLower(strings.TrimSpace(provider))
	observedAt := auth.Quota.ObservedAt
	for _, preferredName := range recoverySignalNames(strings.ToLower(strings.TrimSpace(provider)), strings.ToLower(canonicalModelKey(model))) {
		for key, rawValue := range auth.Quota.Signals {
			if !strings.EqualFold(strings.TrimSpace(key), preferredName) {
				continue
			}
			kind, ok := classifyRecoverySignalKind(provider, key)
			if !ok {
				continue
			}
			candidate, ok := parseRecoverySignalTime(rawValue, kind, observedAt)
			if ok && candidate.After(now) {
				return candidate, strings.ToLower(strings.TrimSpace(key))
			}
		}
	}
	return time.Time{}, ""
}

type recoverySignalKind uint8

const (
	recoverySignalAbsolute recoverySignalKind = iota + 1
	recoverySignalAfterSeconds
)

func classifyRecoverySignalKind(provider, key string) (recoverySignalKind, bool) {
	lowerKey := strings.ToLower(strings.TrimSpace(key))
	normalizedKey := strings.NewReplacer("-", "_", ".", "_").Replace(lowerKey)
	absolute := strings.HasSuffix(lowerKey, "-reset-at") || strings.HasSuffix(lowerKey, "-reset") ||
		strings.HasSuffix(normalizedKey, "_reset_at") || strings.HasSuffix(normalizedKey, "_reset")
	afterSeconds := strings.HasSuffix(lowerKey, "-reset-after-seconds") || strings.HasSuffix(normalizedKey, "_reset_after_seconds") ||
		lowerKey == "retry-after" || normalizedKey == "retry_after"
	if !absolute && !afterSeconds {
		return 0, false
	}
	switch provider {
	case "codex":
		if !strings.HasPrefix(lowerKey, "x-codex-") && lowerKey != "retry-after" {
			return 0, false
		}
	case "claude":
		if !strings.HasPrefix(lowerKey, "anthropic-ratelimit-unified-") && lowerKey != "retry-after" {
			return 0, false
		}
	case "devin":
		if !strings.HasSuffix(normalizedKey, "_reset_at") && !strings.HasSuffix(normalizedKey, "_reset") {
			return 0, false
		}
	default:
		// Unknown providers may still expose a conventional reset field. Keep
		// the match narrow so unrelated quota signals are not treated as dates.
		if !strings.Contains(lowerKey, "reset") && lowerKey != "retry-after" {
			return 0, false
		}
	}
	if afterSeconds {
		return recoverySignalAfterSeconds, true
	}
	return recoverySignalAbsolute, true
}

func parseRecoverySignalTime(rawValue string, kind recoverySignalKind, observedAt time.Time) (time.Time, bool) {
	rawValue = strings.TrimSpace(rawValue)
	if rawValue == "" {
		return time.Time{}, false
	}
	if kind == recoverySignalAfterSeconds {
		if observedAt.IsZero() {
			return time.Time{}, false
		}
		seconds, errParse := strconv.ParseFloat(rawValue, 64)
		if errParse != nil || math.IsNaN(seconds) || math.IsInf(seconds, 0) || seconds < 0 {
			if parsedHTTP, errHTTP := http.ParseTime(rawValue); errHTTP == nil {
				return parsedHTTP, true
			}
			return time.Time{}, false
		}
		return observedAt.Add(time.Duration(seconds * float64(time.Second))), true
	}
	if unixSeconds, errParse := strconv.ParseInt(rawValue, 10, 64); errParse == nil {
		if unixSeconds > 1_000_000_000_000 {
			return time.UnixMilli(unixSeconds), true
		}
		return time.Unix(unixSeconds, 0), true
	}
	if parsedRFC3339, errRFC3339 := time.Parse(time.RFC3339, rawValue); errRFC3339 == nil {
		return parsedRFC3339, true
	}
	if parsedHTTP, errHTTP := http.ParseTime(rawValue); errHTTP == nil {
		return parsedHTTP, true
	}
	return time.Time{}, false
}

func greedySoonestRecoveryWeights(auths []*Auth, provider, model string, now time.Time, halfLife time.Duration) ([]*Auth, map[string]int64, error) {
	return greedySoonestRecoveryWeightsWithFactors(auths, provider, model, now, halfLife, nil)
}

// greedySoonestRecoveryFactors evaluates a cached-data estimate for dry runs.
func greedySoonestRecoveryFactors(auths []*Auth, provider, model string, now time.Time, halfLife time.Duration) (map[string]routing.StrategyWeight, error) {
	factors := make(map[string]routing.StrategyWeight, len(auths))
	_, _, err := greedySoonestRecoveryWeightsWithFactors(auths, provider, model, now, halfLife, factors)
	return factors, err
}

// greedySoonestRecoveryWeightsWithFactors records explanations only when requested.
// The recorded deadlines and weights are the exact values used by the picker.
func greedySoonestRecoveryWeightsWithFactors(auths []*Auth, provider, model string, now time.Time, halfLife time.Duration, factors map[string]routing.StrategyWeight) ([]*Auth, map[string]int64, error) {
	if halfLife <= 0 {
		halfLife = defaultGreedySoonestRecoveryHalfLife
	}
	deadlines := make(map[string]time.Time, len(auths))
	weighted := make([]*Auth, 0, len(auths))
	var earliest time.Time
	for _, auth := range auths {
		if auth == nil {
			continue
		}
		deadline, source, ok := authRecoveryTimestampWithSourceAt(auth, provider, model, now)
		if !ok {
			return nil, nil, greedySoonestRecoveryTimestampError(provider, model)
		}
		deadlines[auth.ID] = deadline
		weighted = append(weighted, auth)
		if factors != nil {
			factors[auth.ID] = routing.StrategyWeight{RecoveryAtMs: deadline.UnixMilli(), RecoverySource: source}
		}
		if earliest.IsZero() || deadline.Before(earliest) {
			earliest = deadline
		}
	}
	if earliest.IsZero() {
		return nil, nil, greedySoonestRecoveryTimestampError(provider, model)
	}
	weights := make(map[string]int64, len(weighted))
	for _, auth := range weighted {
		delay := deadlines[auth.ID].Sub(earliest)
		base := greedySoonestRecoveryWeight(delay, halfLife)
		quotaProvider := QuotaRecoveryProviderForAuth(auth)
		tier, source, multiplier := gsrAllowanceDetails(auth, quotaProvider)
		remaining, observed := gsrRemainingFraction(auth, quotaProvider, model, now)
		if !observed && source != "override" {
			multiplier = 1
		}
		quotaWeight := multiplyGSRWeight(base, multiplier)
		if observed {
			quotaWeight = max(1, int64(math.Round(float64(quotaWeight)*remaining)))
		}
		configWeight := authWeight(auth)
		weight := quotaWeight + configWeight
		weights[auth.ID] = weight
		if factors != nil {
			f := factors[auth.ID]
			f.DelayMs = delay.Milliseconds()
			f.Decay = math.Exp(-float64(delay) / float64(halfLife))
			f.BaseWeight, f.TierMultiplier, f.ConfigWeight, f.Weight = base, multiplier, configWeight, weight
			if observed {
				f.RemainingQuotaFraction = new(remaining)
			}
			f.Tier = []string{"unknown", "standard", "pro", "premium", "max", "elite"}[tier]
			f.TierSource = source
			factors[auth.ID] = f
		}
	}
	return weighted, weights, nil
}

func routingGSRFactors(ctx context.Context, size int) map[string]routing.StrategyWeight {
	if ctx != nil {
		if c, _ := ctx.Value(routingCaptureKey{}).(*routingCapture); c != nil {
			return make(map[string]routing.StrategyWeight, size)
		}
	}
	return nil
}

func greedySoonestRecoveryWeight(delay time.Duration, halfLife time.Duration) int64 {
	if delay < 0 {
		delay = 0
	}
	if halfLife <= 0 {
		halfLife = defaultGreedySoonestRecoveryHalfLife
	}
	decay := math.Exp(-float64(delay) / float64(halfLife))
	if decay <= 0 || math.IsNaN(decay) {
		return 1
	}
	weight := decay * float64(greedySoonestRecoveryWeightScale)
	if weight < 1 {
		return 1
	}
	if weight >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	return int64(weight)
}

func greedySoonestRecoveryTimestampError(provider, model string) error {
	message := "greedy-soonest-recovery requires cached provider recovery timestamps for eligible auths"
	if strings.TrimSpace(provider) != "" {
		message += " via " + strings.TrimSpace(provider)
	}
	if strings.TrimSpace(model) != "" {
		message += " for model " + strings.TrimSpace(model)
	}
	return &Error{
		Code:       "gsr_recovery_timestamp_missing",
		Message:    message,
		Retryable:  false,
		HTTPStatus: http.StatusServiceUnavailable,
	}
}

// maxSmoothWeightedStateEntries is the floor bound on a single accumulator map so
// permanently removed credentials cannot leak entries on small pools. Larger pools scale
// their prune bound with the historical peak size (2*peak) so transient retry exclusions
// and cooldowns never wipe accumulated credits.
const maxSmoothWeightedStateEntries = 1024

// prepare syncs the configured weights into the state without discarding accumulated
// credits. Credits are reset only when a credential's configured weight actually changes,
// never when the candidate set shrinks temporarily (retry exclusions, cooldowns, session
// affinity), because discarding credits there would collapse selection onto the first
// candidate in slice order.
func (s *smoothWeightedState) prepare(weights map[string]int64) {
	if len(weights) > s.peak {
		s.peak = len(weights)
	}
	if s.current == nil || weightsConfigChanged(s.weights, weights) {
		s.current = make(map[string]int64, len(weights))
	}
	if s.weights == nil {
		s.weights = make(map[string]int64, len(weights))
	}
	for authID, weight := range weights {
		s.weights[authID] = weight
	}
	s.pruneStale(weights)
}

func (s *smoothWeightedState) pruneLimit() int {
	if scaled := 2 * s.peak; scaled > maxSmoothWeightedStateEntries {
		return scaled
	}
	return maxSmoothWeightedStateEntries
}

// pruneStale drops entries for credentials outside the current candidate set, but only
// once a map exceeds the scaled safety bound, so transient exclusions keep their credits.
func (s *smoothWeightedState) pruneStale(weights map[string]int64) {
	limit := s.pruneLimit()
	if len(s.current) <= limit && len(s.weights) <= limit {
		return
	}
	for authID := range s.current {
		if _, ok := weights[authID]; !ok {
			delete(s.current, authID)
		}
	}
	for authID := range s.weights {
		if _, ok := weights[authID]; !ok {
			delete(s.weights, authID)
		}
	}
}

// weightsConfigChanged reports whether any credential present in both vectors has a
// different configured weight. Credentials that are merely missing from one side are
// ignored, since a candidate subset is not a configuration change.
func weightsConfigChanged(left, right map[string]int64) bool {
	if len(left) == 0 {
		return false
	}
	for authID, weight := range right {
		if previous, ok := left[authID]; ok && previous != weight {
			return true
		}
	}
	return false
}

func authWeightVector(auths []*Auth) map[string]int64 {
	weights := make(map[string]int64, len(auths))
	for _, auth := range auths {
		if auth == nil {
			continue
		}
		if weight := authWeight(auth); weight > 0 {
			weights[auth.ID] = weight
		}
	}
	return weights
}

func pickSmoothWeightedAuth(auths []*Auth, current map[string]int64) *Auth {
	weights := authWeightVector(auths)
	return pickSmoothWeightedAuthWithWeights(auths, weights, current)
}

func pickSmoothWeightedAuthWithWeights(auths []*Auth, weights, current map[string]int64) *Auth {
	var picked *Auth
	var pickedCurrent int64
	var totalWeight int64
	for _, auth := range auths {
		if auth == nil {
			continue
		}
		weight := weights[auth.ID]
		if weight <= 0 {
			continue
		}
		current[auth.ID] = saturatingAddInt64(current[auth.ID], weight)
		totalWeight = saturatingAddInt64(totalWeight, weight)
		if picked == nil || current[auth.ID] > pickedCurrent {
			picked = auth
			pickedCurrent = current[auth.ID]
		}
	}
	if picked == nil {
		return nil
	}
	current[picked.ID] = saturatingAddInt64(current[picked.ID], -totalWeight)
	return picked
}

func saturatingAddInt64(value, delta int64) int64 {
	if delta > 0 && value > math.MaxInt64-delta {
		return math.MaxInt64
	}
	if delta < 0 && value < math.MinInt64-delta {
		return math.MinInt64
	}
	return value + delta
}

// Pick selects the first available auth for the provider in a deterministic manner.
func (s *FillFirstSelector) Pick(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth) (*Auth, error) {
	_ = opts
	now := time.Now()
	available, err := getSelectorAvailableAuths(ctx, auths, provider, model, now)
	if err != nil {
		return nil, err
	}
	available = preferCodexWebsocketAuths(ctx, provider, available)
	captureStrategyPick(ctx, routing.StrategyFillFirst, available, model, 0, "", nil, available[0])
	return available[0], nil
}

// IsAuthAvailableForModel reports whether auth is eligible for selection on model at now.
func IsAuthAvailableForModel(auth *Auth, model string, now time.Time) bool {
	blocked, _, _ := isAuthBlockedForModel(auth, model, now)
	return !blocked
}

func isAuthBlockedForModel(auth *Auth, model string, now time.Time) (bool, blockReason, time.Time) {
	return isAuthBlockedForModelForRequest(nil, auth, model, now)
}

func isAuthBlockedForModelForRequest(ctx context.Context, auth *Auth, model string, now time.Time, clientHeaders ...http.Header) (bool, blockReason, time.Time) {
	if auth == nil {
		return true, blockReasonOther, time.Time{}
	}
	if auth.Disabled || auth.Status == StatusDisabled {
		return true, blockReasonDisabled, time.Time{}
	}
	if codexRefreshMissingAccessForRequest(ctx, auth, clientHeaders...) {
		return true, blockReasonOther, time.Time{}
	}
	if hasUnauthorizedAuthFailure(auth) {
		return true, blockReasonOther, time.Time{}
	}
	if exp, ok := auth.AccessTokenExpirationTimeForRequest(ctx, clientHeaders...); ok && !exp.IsZero() && !exp.After(now) {
		return true, blockReasonOther, time.Time{}
	}
	if authForce := effectiveAuthCooldownUntil(auth); authForce.After(now) && auth.NextRetryAfter.After(now) {
		next := authForce
		if auth.Quota.Exceeded && auth.Quota.Reason == "credential_quota" && auth.Quota.NextRecoverAt.After(next) {
			next = auth.Quota.NextRecoverAt
		}
		if model != "" && len(auth.ModelStates) > 0 {
			modelKey := canonicalModelLookupKey(model)
			for stateModel, state := range auth.ModelStates {
				if state == nil || modelStateLookupKey(auth, stateModel) != modelKey {
					continue
				}
				if state.Status == StatusDisabled {
					return true, blockReasonDisabled, time.Time{}
				}
				stateBlocked, _, stateNext := availabilityBlock(state.Unavailable, state.Quota.Exceeded, state.NextRetryAfter, state.Quota.NextRecoverAt, now)
				if stateBlocked && stateNext.After(next) {
					next = stateNext
				}
			}
		}
		return true, blockReasonCooldown, next
	}
	if auth.Quota.Exceeded && auth.Quota.Reason == "credential_quota" && auth.Quota.NextRecoverAt.After(now) {
		credNext := auth.Quota.NextRecoverAt
		if model != "" && len(auth.ModelStates) > 0 {
			modelKey := canonicalModelLookupKey(model)
			for stateModel, state := range auth.ModelStates {
				if state == nil || modelStateLookupKey(auth, stateModel) != modelKey {
					continue
				}
				if state.Status == StatusDisabled {
					return true, blockReasonDisabled, time.Time{}
				}
				stateBlocked, _, next := availabilityBlock(state.Unavailable, state.Quota.Exceeded, state.NextRetryAfter, state.Quota.NextRecoverAt, now)
				if stateBlocked && next.After(credNext) {
					credNext = next
				}
			}
		}
		return true, blockReasonCooldown, credNext
	}
	if !auth.credentialRetryAfter.IsZero() && auth.credentialRetryAfter.After(now) {
		credNext := auth.credentialRetryAfter
		if model != "" && len(auth.ModelStates) > 0 {
			modelKey := canonicalModelLookupKey(model)
			for stateModel, state := range auth.ModelStates {
				if state == nil || modelStateLookupKey(auth, stateModel) != modelKey {
					continue
				}
				if state.Status == StatusDisabled {
					return true, blockReasonDisabled, time.Time{}
				}
				stateBlocked, _, next := availabilityBlock(state.Unavailable, state.Quota.Exceeded, state.NextRetryAfter, state.Quota.NextRecoverAt, now)
				if stateBlocked && next.After(credNext) {
					credNext = next
				}
			}
		}
		return true, blockReasonOther, credNext
	}
	unavailable := codexRefreshUnavailableForRequest(ctx, auth, now, clientHeaders...)
	if model != "" {
		if len(auth.ModelStates) > 0 {
			modelKey := canonicalModelLookupKey(model)
			matched := false
			blocked := false
			blockedReason := blockReasonNone
			nextRetry := time.Time{}
			for stateModel, state := range auth.ModelStates {
				if state == nil || modelStateLookupKey(auth, stateModel) != modelKey {
					continue
				}
				matched = true
				if state.Status == StatusDisabled {
					return true, blockReasonDisabled, time.Time{}
				}
				stateBlocked, reason, next := availabilityBlock(state.Unavailable, state.Quota.Exceeded, state.NextRetryAfter, state.Quota.NextRecoverAt, now)
				if !stateBlocked {
					continue
				}
				if next.IsZero() {
					return true, reason, time.Time{}
				}
				if !blocked || next.After(nextRetry) || (next.Equal(nextRetry) && reason == blockReasonCooldown) {
					blocked = true
					blockedReason = reason
					nextRetry = next
				}
			}
			if matched {
				return blocked, blockedReason, nextRetry
			}
			return false, blockReasonNone, time.Time{}
		}
		return availabilityBlock(unavailable, auth.Quota.Exceeded, auth.NextRetryAfter, auth.Quota.NextRecoverAt, now)
	}
	quotaExceeded := auth.Quota.Exceeded
	// When model is empty and the credential has individual model states, auth.Quota.Exceeded
	// is an aggregate of single-model quota cooldowns (reason "quota"). As long as the credential
	// itself is not unavailable (not all models failed) and not under a credential-wide quota,
	// do not treat individual model cooldowns as blocking the entire credential.
	if len(auth.ModelStates) > 0 && auth.Quota.Reason != "credential_quota" && !unavailable {
		quotaExceeded = false
	}
	return availabilityBlock(unavailable, quotaExceeded, auth.NextRetryAfter, auth.Quota.NextRecoverAt, now)
}

func availabilityBlock(unavailable, quotaExceeded bool, nextRetryAfter, nextRecoverAt, now time.Time) (bool, blockReason, time.Time) {
	if !unavailable && !quotaExceeded {
		return false, blockReasonNone, time.Time{}
	}

	hasRecoveryTime := !nextRetryAfter.IsZero() || !nextRecoverAt.IsZero()
	var next time.Time
	for _, candidate := range []time.Time{nextRetryAfter, nextRecoverAt} {
		if candidate.After(now) && (next.IsZero() || candidate.After(next)) {
			next = candidate
		}
	}
	if !next.IsZero() {
		if quotaExceeded {
			return true, blockReasonCooldown, next
		}
		return true, blockReasonOther, next
	}
	if hasRecoveryTime {
		return false, blockReasonNone, time.Time{}
	}
	return true, blockReasonOther, time.Time{}
}

// SessionAffinitySelector wraps another selector with session-sticky behavior.
// It extracts session ID from multiple sources and maintains session-to-auth
// mappings with automatic failover when the bound auth becomes unavailable.
type SessionAffinitySelector struct {
	fallback          Selector
	cache             *SessionCache
	absoluteCache     *SessionCache
	matcher           *cliproxysession.MerklePrefixMatcher
	subagentAffinity  bool
	rebindOnQuotaOnly bool
	rebindOnNever     bool
	absoluteEnabled   bool
	absoluteTargets   map[string]struct{}
	// absoluteOnly leaves requests outside ASA to the fallback strategy.
	absoluteOnly bool
}

const (
	// SessionAffinityRebindOnAny rebinds the session on any credential-attributed failure (default).
	SessionAffinityRebindOnAny = "any"
	// SessionAffinityRebindOnQuota preserves the existing session binding across transient failures
	// and only rebinds on quota, auth, model-support, or permanent unavailability.
	SessionAffinityRebindOnQuota = "quota"
	// SessionAffinityRebindOnNever preserves the existing session binding across all failures
	// and refuses to fail over a bound session to another credential.
	SessionAffinityRebindOnNever = "never"
)

func normalizeSessionAffinityRebindOn(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case SessionAffinityRebindOnQuota:
		return SessionAffinityRebindOnQuota
	case SessionAffinityRebindOnNever:
		return SessionAffinityRebindOnNever
	default:
		return SessionAffinityRebindOnAny
	}
}

// normalizeAbsoluteAffinityTargets parses "<kind>-<provider>" credential types such as
// "oauth-antigravity" or "apikey-claude". Unset defaults to OAuth Antigravity.
func normalizeAbsoluteAffinityTargets(values []string) map[string]struct{} {
	if len(values) == 0 {
		values = []string{"oauth-antigravity"}
	}
	targets := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = strings.ToLower(strings.TrimSpace(value))
		kind, provider, ok := strings.Cut(value, "-")
		if ok && provider != "" && (kind == AuthKindOAuth || kind == AuthKindAPIKey) {
			targets[value] = struct{}{}
		}
	}
	return targets
}

func absoluteAffinityTargetKey(auth *Auth) string {
	if auth == nil {
		return ""
	}
	return auth.AuthKind() + "-" + strings.ToLower(strings.TrimSpace(auth.Provider))
}

func isAbsoluteAffinityTarget(auth *Auth, targets map[string]struct{}) bool {
	_, ok := targets[absoluteAffinityTargetKey(auth)]
	return ok
}

// absoluteKeys returns the ASA binding keys when ASA governs a request for provider:
// ASA is enabled, a target credential type belongs to provider, and the request has a session.
// fallbackKey is the earlier identity of the same conversation, such as the first-turn hash.
func (s *SessionAffinitySelector) absoluteKeys(provider, model string, opts cliproxyexecutor.Options) (key, fallbackKey string) {
	if s == nil || !s.absoluteEnabled {
		return "", ""
	}
	provider = strings.ToLower(strings.TrimSpace(provider))
	covered := false
	for target := range s.absoluteTargets {
		if _, targetProvider, _ := strings.Cut(target, "-"); targetProvider == provider {
			covered = true
			break
		}
	}
	if !covered {
		return "", ""
	}
	primaryID, fallbackID := extractSessionIDs(opts.Headers, opts.OriginalRequest, opts.Metadata)
	if primaryID == "" {
		return "", ""
	}
	format := func(id string) string {
		return "absolute::" + provider + "::" + cliproxysession.BoundSessionIdentity(id) + "::" + canonicalModelKey(model)
	}
	key = format(primaryID)
	if fallbackID != "" && fallbackID != primaryID {
		fallbackKey = format(fallbackID)
	}
	return key, fallbackKey
}

// boundMixedAbsoluteKeys returns the ASA keys of a mixed-provider request whose session is
// already bound under one of the target providers. Unbound sessions return no keys: routing
// runs normally and bindMixedAbsolute binds only when it picks a target credential.
func (s *SessionAffinitySelector) boundMixedAbsoluteKeys(model string, opts cliproxyexecutor.Options) (key, fallbackKey string) {
	for target := range s.absoluteTargets {
		_, provider, _ := strings.Cut(target, "-")
		key, fallbackKey = s.absoluteKeys(provider, model, opts)
		if _, _, ok := s.lookupAbsolute(key, fallbackKey); ok {
			return key, fallbackKey
		}
	}
	return "", ""
}

// bindMixedAbsolute stages a binding for an unbound mixed-provider session when routing picked a target credential.
func (s *SessionAffinitySelector) bindMixedAbsolute(ctx context.Context, model string, opts cliproxyexecutor.Options, auth *Auth) {
	if !isAbsoluteAffinityTarget(auth, s.absoluteTargets) {
		return
	}
	_, provider, _ := strings.Cut(absoluteAffinityTargetKey(auth), "-")
	key, fallbackKey := s.absoluteKeys(provider, model, opts)
	if key == "" {
		return
	}
	captureAbsoluteAffinity(ctx)
	if c, _ := ctx.Value(routingCaptureKey{}).(*routingCapture); c == nil || c.trace.Affinity == nil || c.trace.Affinity.State != routing.AffinityKept {
		captureAffinity(ctx, routing.AffinityNew, "")
	}
	s.stageAbsolute(ctx, provider, opts, auth.ID, key, fallbackKey)
}

// lookupAbsolute finds the binding under key, then under fallbackKey.
func (s *SessionAffinitySelector) lookupAbsolute(key, fallbackKey string) (authID, boundKey string, ok bool) {
	for _, candidate := range []string{key, fallbackKey} {
		if candidate == "" {
			continue
		}
		if authID, _, _, ok = s.absoluteCache.LookupBinding(candidate); ok {
			return authID, candidate, true
		}
	}
	return "", "", false
}

type sessionAffinityTransientAuthIDsKey struct{}

func withSessionAffinityTransientAuthIDs(ctx context.Context, authIDs map[string]struct{}) context.Context {
	if len(authIDs) == 0 {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, sessionAffinityTransientAuthIDsKey{}, authIDs)
}

func sessionAffinityTransientAuthIDsFromContext(ctx context.Context) map[string]struct{} {
	if ctx == nil {
		return nil
	}
	authIDs, _ := ctx.Value(sessionAffinityTransientAuthIDsKey{}).(map[string]struct{})
	return authIDs
}

func shouldRebindSessionAffinityOnError(err *Error) bool {
	if err == nil || shouldSkipCredentialCooldown(err) {
		return false
	}
	if isModelSupportResultError(err) || isCloudflareChallengeResultError(err) || isInvalidGrantResultError(err) || isCreditBalanceTooLowResultError(err) {
		return true
	}
	switch statusCodeFromResult(err) {
	case http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusForbidden, http.StatusNotFound, http.StatusTooManyRequests:
		return true
	default:
		return false
	}
}

func isAuthBlockedByQuotaOrAuthForModel(auth *Auth, model string, now time.Time) bool {
	return isAuthBlockedByQuotaOrAuthForModelForRequest(nil, auth, model, now)
}

func isAuthBlockedByQuotaOrAuthForModelForRequest(ctx context.Context, auth *Auth, model string, now time.Time, clientHeaders ...http.Header) bool {
	if auth == nil {
		return true
	}
	if auth.Disabled || auth.Status == StatusDisabled {
		return true
	}
	if codexRefreshMissingAccessForRequest(ctx, auth, clientHeaders...) {
		return true
	}
	if hasUnauthorizedAuthFailure(auth) {
		return true
	}
	if exp, ok := auth.AccessTokenExpirationTimeForRequest(ctx, clientHeaders...); ok && !exp.IsZero() && !exp.After(now) {
		return true
	}
	if auth.Quota.Exceeded && auth.Quota.Reason == "credential_quota" && (auth.Quota.NextRecoverAt.IsZero() || auth.Quota.NextRecoverAt.After(now)) {
		return true
	}
	if model != "" && len(auth.ModelStates) > 0 {
		modelKey := canonicalModelLookupKey(model)
		for stateModel, state := range auth.ModelStates {
			if state == nil || modelStateLookupKey(auth, stateModel) != modelKey {
				continue
			}
			if state.Status == StatusDisabled {
				return true
			}
			if isStateBlockedByQuotaOrAuth(state.Unavailable, state.Quota, state.NextRetryAfter, state.LastError, now) {
				return true
			}
		}
		return false
	}
	quota := auth.Quota
	unavailable := codexRefreshUnavailableForRequest(ctx, auth, now, clientHeaders...)
	if len(auth.ModelStates) > 0 && auth.Quota.Reason != "credential_quota" && !unavailable {
		quota.Exceeded = false
	}
	return isStateBlockedByQuotaOrAuth(unavailable, quota, auth.NextRetryAfter, auth.LastError, now)
}

func isStateBlockedByQuotaOrAuth(unavailable bool, quota QuotaState, nextRetryAfter time.Time, lastErr *Error, now time.Time) bool {
	if quota.Exceeded && (quota.NextRecoverAt.IsZero() || quota.NextRecoverAt.After(now)) {
		return true
	}
	blocked, _, _ := availabilityBlock(unavailable, quota.Exceeded, nextRetryAfter, quota.NextRecoverAt, now)
	if !blocked {
		return lastErr != nil && shouldRebindSessionAffinityOnError(lastErr)
	}
	if lastErr != nil {
		return shouldRebindSessionAffinityOnError(lastErr)
	}
	return nextRetryAfter.IsZero() && quota.NextRecoverAt.IsZero()
}

func (s *SessionAffinitySelector) shouldPreserveBindingWhenUnavailable(ctx context.Context, candidates []*Auth, model, authID string, now time.Time) bool {
	if isLoadLimitedAffinity(ctx, authID) {
		return true
	}
	if s == nil || (!s.rebindOnQuotaOnly && !s.rebindOnNever) || authID == "" {
		return false
	}
	if ctx != nil {
		if validated, _ := ctx.Value(prevalidatedAuthCandidatesKey{}).(bool); validated {
			transientAuthIDs := sessionAffinityTransientAuthIDsFromContext(ctx)
			_, ok := transientAuthIDs[authID]
			return ok
		}
	}
	for _, candidate := range candidates {
		if candidate != nil && candidate.ID == authID {
			return !isAuthBlockedByQuotaOrAuthForModelForRequest(ctx, candidate, model, now)
		}
	}
	return false
}

func (s *SessionAffinitySelector) unavailableBoundAuthError(ctx context.Context, candidates []*Auth, model, authID string, now time.Time) *Error {
	if s.shouldPreserveBindingWhenUnavailable(ctx, candidates, model, authID, now) {
		return &Error{
			Code:       "session_auth_retry",
			Message:    "bound session credential is transiently unavailable",
			Retryable:  true,
			HTTPStatus: http.StatusServiceUnavailable,
		}
	}
	return &Error{
		Code:       "session_auth_unavailable",
		Message:    "bound session credential is unavailable",
		Retryable:  false,
		HTTPStatus: http.StatusTooManyRequests,
	}
}

// SessionAffinityConfig configures the session affinity selector.
type SessionAffinityConfig struct {
	Fallback         Selector
	TTL              time.Duration
	SubagentAffinity *bool
	RebindOn         string
	// Persistent uses the existing local KV store for restart continuity.
	Persistent      bool
	Absolute        bool
	AbsoluteTargets []string
	// AbsoluteOnly disables regular session affinity while keeping ASA.
	AbsoluteOnly bool
}

// NewSessionAffinitySelector creates a new session-aware selector.
func NewSessionAffinitySelector(fallback Selector) *SessionAffinitySelector {
	return NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback: fallback,
		TTL:      time.Hour,
	})
}

// NewSessionAffinitySelectorWithConfig creates a selector with custom configuration.
func NewSessionAffinitySelectorWithConfig(cfg SessionAffinityConfig) *SessionAffinitySelector {
	if cfg.Fallback == nil {
		cfg.Fallback = &RoundRobinSelector{}
	}
	if cfg.TTL <= 0 {
		cfg.TTL = time.Hour
	}
	subagentAffinity := true
	if cfg.SubagentAffinity != nil {
		subagentAffinity = *cfg.SubagentAffinity
	}
	rebindMode := normalizeSessionAffinityRebindOn(cfg.RebindOn)
	return &SessionAffinitySelector{
		fallback:          cfg.Fallback,
		cache:             newSessionCache(cfg.TTL, defaultMaxSessionEntries, cfg.Persistent),
		absoluteCache:     newSessionCacheWithPrefix(cfg.TTL, defaultMaxSessionEntries, cfg.Persistent, true, "routing:absolute-session-affinity:v1:"),
		matcher:           cliproxysession.NewMerklePrefixMatcherWithConfig(cliproxysession.MerklePrefixMatcherConfig{TTL: cfg.TTL, Persistent: cfg.Persistent}),
		subagentAffinity:  subagentAffinity,
		rebindOnQuotaOnly: rebindMode == SessionAffinityRebindOnQuota,
		rebindOnNever:     rebindMode == SessionAffinityRebindOnNever,
		absoluteEnabled:   cfg.Absolute,
		absoluteTargets:   normalizeAbsoluteAffinityTargets(cfg.AbsoluteTargets),
		absoluteOnly:      cfg.Absolute && cfg.AbsoluteOnly,
	}
}

// Trees returns a backward-compatible in-memory session tree store.
// Deprecated: Session tree management has moved to Home.
func (s *SessionAffinitySelector) Trees() *cliproxysession.InMemorySessionTreeStore {
	return cliproxysession.NewInMemorySessionTreeStore(0, time.Hour)
}

type affinityRecoveryPrepareKey struct{}
type affinityDelegateKey struct{}
type affinityDelegate func(context.Context, []*Auth) (*Auth, error)

type affinityRecoveryPrepare func(context.Context, []*Auth, []*Auth) (context.Context, []*Auth, error)

// pickFallback prepares a rule-selected pool only after affinity cannot use a binding.
func (s *SessionAffinitySelector) pickFallback(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, available []*Auth, reservation **weightedReservation) (*Auth, error) {
	fullPool := available
	available = narrowRoutingPool(ctx, available)
	if prepare, ok := ctx.Value(affinityRecoveryPrepareKey{}).(affinityRecoveryPrepare); ok {
		var err error
		ctx, available, err = prepare(ctx, fullPool, available)
		if err != nil {
			return nil, err
		}
	}
	if delegate, ok := ctx.Value(affinityDelegateKey{}).(affinityDelegate); ok {
		return delegate(ctx, available)
	}
	strategyAuths := routingStrategyAuths(ctx, available)
	captureRoutingTier(ctx, strategyAuths)
	picked, err := s.pickWithAffinityReservation(ctx, provider, model, opts, strategyAuths, nil, reservation)
	if picked != nil && appliedRoutingPool(ctx) != nil {
		picked = pickSchedulerAuthByID(available, picked.ID)
	}
	return picked, err
}

// Pick selects an auth with session affinity when possible.
// Explicit Claude Code, Codex, OpenCode, pi, and request-body session signals
// are absolute authority. Requests without those signals use the Merkle LCP
// matcher before retaining the legacy derived/hash fallback behavior.
//
// An established binding outranks credential priority: a bound credential that is still
// available is reused even when a higher-priority credential recovers. Credential priority
// applies to cold bindings, requests without a session, and genuine bound-credential
// failover unless a custom rule supplies the fallback pool.
//
// Note: The cache key includes provider, session ID, and model to handle cases where
// a session uses multiple models (e.g., gemini-2.5-pro and gemini-3-flash-preview)
// that may be supported by different auth credentials, and to avoid cross-provider conflicts.
func (s *SessionAffinitySelector) Pick(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth) (selected *Auth, errPick error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return nil, errContext
	}
	var reservation *weightedReservation
	// Local bindings complete inside Pick; failed selections release speculative credit.
	defer func() { reservation.finish(selected != nil && errPick == nil) }()
	entry := selectorLogEntry(ctx)
	if opts.Metadata == nil {
		opts.Metadata = make(map[string]any)
	}
	if s.absoluteEnabled {
		if selected, handled, errAbsolute := s.pickAbsolute(ctx, provider, model, opts, auths); handled {
			return selected, errAbsolute
		}
		if provider == "mixed" {
			defer func() {
				if errPick == nil && selected != nil {
					s.bindMixedAbsolute(ctx, model, opts, selected)
				}
			}()
		}
	}
	if s.absoluteOnly {
		available, errAvailable := getSelectorAvailableAuthsAcrossPriorities(ctx, auths, provider, model, time.Now())
		if errAvailable != nil {
			return nil, errAvailable
		}
		return s.pickFallback(ctx, provider, model, opts, available, &reservation)
	}
	opts.Metadata[cliproxyexecutor.SessionAffinityProviderMetadataKey] = provider
	opts.Metadata[cliproxyexecutor.SessionAffinityModelMetadataKey] = model

	// Explicit harness identities are absolute authority. The LCP matcher is only
	// consulted when no header, body, or execution-session identity is present.
	explicitID, explicitFallbackID := extractExplicitSessionIDs(opts.Headers, opts.OriginalRequest, opts.Metadata)
	if explicitID == "" {
		if auth, handled, errLCP := s.pickLCP(ctx, provider, model, opts, auths, entry, &reservation); handled || errLCP != nil {
			return auth, errLCP
		}
	} else if opts.Metadata != nil {
		delete(opts.Metadata, cliproxyexecutor.LCPAffinitySessionIDMetadataKey)
		delete(opts.Metadata, cliproxyexecutor.LCPAccessGenerationMetadataKey)
		delete(opts.Metadata, cliproxyexecutor.IsCompactionMetadataKey)
		delete(opts.Metadata, cliproxyexecutor.NodeKindMetadataKey)
		if explicitFallbackID != "" {
			opts.Metadata[cliproxyexecutor.ParentSessionIDMetadataKey] = cliproxysession.BoundSessionIdentity(explicitFallbackID)
		} else {
			delete(opts.Metadata, cliproxyexecutor.ParentSessionIDMetadataKey)
		}
		if isFork, ok := opts.Metadata[cliproxyexecutor.IsForkMetadataKey].(bool); !ok || !isFork {
			delete(opts.Metadata, cliproxyexecutor.IsForkMetadataKey)
		}
	}

	primaryID, fallbackID := explicitID, explicitFallbackID
	if primaryID == "" {
		primaryID, fallbackID = extractSessionIDs(opts.Headers, opts.OriginalRequest, opts.Metadata)
	}
	if primaryID != "" {
		primaryID = cliproxysession.BoundSessionIdentity(primaryID)
		if fallbackID != "" {
			fallbackID = cliproxysession.BoundSessionIdentity(fallbackID)
		}
		if opts.Metadata != nil {
			opts.Metadata[cliproxyexecutor.CanonicalSessionIDMetadataKey] = primaryID
		}
	}
	now := time.Now()
	availabilityCandidates := auths
	if _, weighted := s.fallback.(*WeightedRoundRobinSelector); weighted {
		availabilityCandidates = positiveWeightAuths(auths)
	}
	if primaryID == "" {
		fallbackAuths, errAvailable := getSelectorAvailableAuthsAcrossPriorities(ctx, availabilityCandidates, provider, model, now)
		if errAvailable != nil {
			return nil, errAvailable
		}
		entry.Debugf("session-affinity: no session ID extracted, falling back to default selector | provider=%s model=%s", provider, model)
		return s.pickFallback(ctx, provider, model, opts, fallbackAuths, &reservation)
	}

	// A single availability pass serves both lookups: the bound credential is validated against
	// every priority tier, while the fallback selector keeps seeing only the highest tier.
	available, err := getSelectorAvailableAuthsAcrossPriorities(ctx, availabilityCandidates, provider, model, now)
	if err != nil && !s.rebindOnNever {
		return nil, err
	}

	modelKey := canonicalModelKey(model)
	cacheKey := provider + "::" + primaryID + "::" + modelKey
	isFork := false
	if opts.Metadata != nil {
		if forkFlag, ok := opts.Metadata[cliproxyexecutor.IsForkMetadataKey].(bool); ok && forkFlag {
			isFork = true
		}
	}
	isSubagent := !isFork && isSubagentSession(primaryID, fallbackID)
	fallbackKey := ""
	if fallbackID != "" && fallbackID != primaryID {
		fallbackKey = provider + "::" + fallbackID + "::" + modelKey
	}
	bind := func(authID string, recordSelection bool) {
		keys := []string{cacheKey}
		if fallbackKey != "" && !isSubagent && !isFork {
			keys = append(keys, fallbackKey)
		}
		if !recordSelection {
			s.cache.SetAliases(authID, keys...)
			return
		}
		bindingProvider := canonicalSchedulingProvider(provider)
		for _, candidate := range auths {
			if candidate != nil && candidate.ID == authID {
				if candidateProvider := canonicalSchedulingProvider(executorKeyFromAuth(candidate)); candidateProvider != "" {
					bindingProvider = candidateProvider
				}
				break
			}
		}
		s.cache.setAliases(authID, sessionBinding{provider: bindingProvider, sessionID: primaryID, boundAt: time.Now(), requestID: coreusage.ProxyRequestIDFromContext(ctx)}, keys...)
	}

	if cachedAuthID, ok := s.cache.GetAndRefresh(cacheKey); ok {
		captureAffinityBinding(ctx, s.cache, cacheKey)
		captureAffinity(ctx, routing.AffinityBroken, cachedAuthID)
		for _, auth := range available {
			if auth.ID == cachedAuthID {
				bind(auth.ID, true)
				captureAffinity(ctx, routing.AffinityKept, cachedAuthID)
				captureAffinityRules(ctx, available)
				entry.Infof("session-affinity: cache hit | session=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), auth.ID, provider, model)
				return s.pickWithAffinityReservation(ctx, provider, model, opts, available, auth, &reservation)
			}
		}
		if s.rebindOnNever && !isLoadLimitedAffinity(ctx, cachedAuthID) {
			bind(cachedAuthID, false)
			errBound := s.unavailableBoundAuthError(ctx, availabilityCandidates, model, cachedAuthID, now)
			entry.Infof("session-affinity: cache hit but bound auth unavailable, refusing failover | session=%s bound_auth=%s code=%s provider=%s model=%s", truncateSessionID(primaryID), cachedAuthID, errBound.Code, provider, model)
			return nil, errBound
		}
		if err != nil {
			return nil, err
		}
		// Cached auth not available, reselect via fallback selector for even distribution
		auth, err := s.pickFallback(ctx, provider, model, opts, available, &reservation)
		if err != nil {
			return nil, err
		}
		if auth == nil {
			return nil, nil
		}
		if s.shouldPreserveBindingWhenUnavailable(ctx, availabilityCandidates, model, cachedAuthID, now) {
			bind(cachedAuthID, false)
			captureAffinity(ctx, routing.AffinityHeld, cachedAuthID)
			entry.Infof("session-affinity: cache hit but auth transiently unavailable, failover without rebinding | session=%s bound_auth=%s failover_auth=%s provider=%s model=%s", truncateSessionID(primaryID), cachedAuthID, auth.ID, provider, model)
			return auth, nil
		}
		bind(auth.ID, true)
		entry.Infof("session-affinity: cache hit but auth unavailable, reselected | session=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), auth.ID, provider, model)
		return auth, nil
	}

	if isSubagent && s.subagentAffinity && isGuardianRequest(opts.Headers) {
		providers := make(map[string]struct{})
		schedulingProvider := canonicalSchedulingProvider(provider)
		for _, candidate := range available {
			candidateProvider := canonicalSchedulingProvider(executorKeyFromAuth(candidate))
			if candidateProvider == "" {
				candidateProvider = schedulingProvider
			}
			if schedulingProvider == "mixed" || candidateProvider == schedulingProvider {
				providers[candidateProvider] = struct{}{}
			}
		}
		if parentAuthID := s.cache.latestSessionAuth(fallbackID, providers); parentAuthID != "" {
			for _, auth := range available {
				if auth.ID == parentAuthID {
					bind(auth.ID, true)
					entry.Infof("session-affinity: guardian inherited parent binding | session=%s parent=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), truncateSessionID(fallbackID), auth.ID, provider, model)
					return s.pickWithAffinityReservation(ctx, provider, model, opts, available, auth, &reservation)
				}
			}
		}
	}

	if fallbackKey != "" {
		if cachedAuthID, ok := s.cache.Get(fallbackKey); ok {
			captureAffinityBinding(ctx, s.cache, fallbackKey)
			for _, auth := range available {
				if auth.ID == cachedAuthID {
					if !isSubagent || s.subagentAffinity {
						bind(auth.ID, true)
						captureAffinity(ctx, routing.AffinityKept, cachedAuthID)
						captureAffinityRules(ctx, available)
						if isFork {
							entry.Infof("session-affinity: fork cache hit | session=%s parent=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), truncateSessionID(fallbackID), auth.ID, provider, model)
						} else {
							entry.Infof("session-affinity: fallback cache hit | session=%s fallback=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), truncateSessionID(fallbackID), auth.ID, provider, model)
						}
						return s.pickWithAffinityReservation(ctx, provider, model, opts, available, auth, &reservation)
					}
				}
			}
			if !isSubagent && !isFork && s.rebindOnNever {
				bind(cachedAuthID, false)
				errBound := s.unavailableBoundAuthError(ctx, availabilityCandidates, model, cachedAuthID, now)
				entry.Infof("session-affinity: fallback cache hit but bound auth unavailable, refusing failover | session=%s fallback=%s bound_auth=%s code=%s provider=%s model=%s", truncateSessionID(primaryID), truncateSessionID(fallbackID), cachedAuthID, errBound.Code, provider, model)
				return nil, errBound
			}
			if !isSubagent && !isFork && s.shouldPreserveBindingWhenUnavailable(ctx, availabilityCandidates, model, cachedAuthID, now) {
				auth, err := s.pickFallback(ctx, provider, model, opts, available, &reservation)
				if err != nil {
					return nil, err
				}
				if auth == nil {
					return nil, nil
				}
				bind(cachedAuthID, false)
				captureAffinity(ctx, routing.AffinityHeld, cachedAuthID)
				entry.Infof("session-affinity: fallback cache hit but auth transiently unavailable, failover without rebinding | session=%s fallback=%s bound_auth=%s failover_auth=%s provider=%s model=%s", truncateSessionID(primaryID), truncateSessionID(fallbackID), cachedAuthID, auth.ID, provider, model)
				return auth, nil
			}
		}
	}

	if err != nil {
		return nil, err
	}
	captureAffinity(ctx, routing.AffinityNew, "")
	auth, err := s.pickFallback(ctx, provider, model, opts, available, &reservation)
	if err != nil {
		return nil, err
	}
	if auth == nil {
		return nil, nil
	}
	bind(auth.ID, true)
	if isFork && fallbackID != "" {
		entry.Infof("session-affinity: fork bound to new auth | session=%s parent=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), truncateSessionID(fallbackID), auth.ID, provider, model)
	} else {
		entry.Infof("session-affinity: cache miss, new binding | session=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), auth.ID, provider, model)
	}
	return auth, nil
}

func (s *SessionAffinitySelector) pickAbsolute(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth) (*Auth, bool, error) {
	key, fallbackKey := s.absoluteKeys(provider, model, opts)
	if provider == "mixed" {
		key, fallbackKey = s.boundMixedAbsoluteKeys(model, opts)
	}
	if key == "" {
		return nil, false, nil
	}
	captureAbsoluteAffinity(ctx)
	targets := make([]*Auth, 0, len(auths))
	for _, auth := range auths {
		if isAbsoluteAffinityTarget(auth, s.absoluteTargets) {
			targets = append(targets, auth)
		}
	}
	if opts.Metadata == nil {
		opts.Metadata = make(map[string]any)
	}
	opts.Metadata[cliproxyexecutor.AbsoluteSessionAffinityMetadataKey] = key
	if authID, boundKey, ok := s.lookupAbsolute(key, fallbackKey); ok {
		captureAffinityBinding(ctx, s.absoluteCache, boundKey)
		for _, auth := range targets {
			if auth.ID != authID {
				continue
			}
			available, errAvailable := getSelectorAvailableAuthsAcrossPriorities(ctx, []*Auth{auth}, provider, model, time.Now())
			if errAvailable == nil && len(available) == 1 {
				if boundKey != key {
					// Later turns carry a new identity; alias it to the conversation's binding.
					s.absoluteCache.SetAliases(auth.ID, key, boundKey)
				}
				captureAffinity(ctx, routing.AffinityKept, auth.ID)
				opts.Metadata[cliproxyexecutor.PinnedAuthMetadataKey] = auth.ID
				return auth, true, nil
			}
			captureAffinity(ctx, routing.AffinityRefused, auth.ID)
			return nil, true, absoluteAffinityUnavailableError(auth.ID, false, errAvailable)
		}
		captureAffinity(ctx, routing.AffinityRefused, authID)
		return nil, true, absoluteAffinityUnavailableError(authID, true, nil)
	}
	captureAffinity(ctx, routing.AffinityNew, "")
	if len(targets) == 0 {
		return nil, true, absoluteAffinityNoTargetError(provider)
	}
	available, errAvailable := getSelectorAvailableAuthsAcrossPriorities(ctx, targets, provider, model, time.Now())
	if errAvailable != nil {
		return nil, true, errAvailable
	}
	// ASA sits below the routing gate: custom rules do not narrow its pool.
	selectionCtx := context.WithValue(ctx, routingPoolKey{}, (*routingPool)(nil))
	strategyAuths := routingStrategyAuths(selectionCtx, available)
	captureRoutingTier(ctx, strategyAuths)
	auth, errPick := s.fallback.Pick(selectionCtx, provider, model, opts, strategyAuths)
	if errPick != nil {
		return nil, true, errPick
	}
	if auth == nil {
		return nil, true, absoluteAffinityNoTargetError(provider)
	}
	s.stageAbsolute(ctx, provider, opts, auth.ID, key, fallbackKey)
	return auth, true, nil
}

// absolutePendingBindingMetadataKey carries a staged ASA binding from Pick to OnResult.
const absolutePendingBindingMetadataKey = "cpa_absolute_pending_binding"

type pendingAbsoluteBinding struct {
	authID      string
	key         string
	fallbackKey string
	binding     sessionBinding
}

// stageAbsolute marks the request as governed by ASA. OnResult writes the permanent
// binding only once the picked credential accepts the request.
func (s *SessionAffinitySelector) stageAbsolute(ctx context.Context, provider string, opts cliproxyexecutor.Options, authID, key, fallbackKey string) {
	opts.Metadata[absolutePendingBindingMetadataKey] = pendingAbsoluteBinding{
		authID: authID, key: key, fallbackKey: fallbackKey,
		binding: sessionBinding{provider: canonicalSchedulingProvider(provider), boundAt: time.Now(), requestID: coreusage.ProxyRequestIDFromContext(ctx)},
	}
	opts.Metadata[cliproxyexecutor.AbsoluteSessionAffinityMetadataKey] = key
	opts.Metadata[cliproxyexecutor.PinnedAuthMetadataKey] = authID
}

func absoluteAffinityNoTargetError(provider string) *Error {
	return &Error{Code: "session_absolute_target_unavailable", Message: fmt.Sprintf("absolute session affinity covers %s, but no eligible target credential is available; refusing fallback", provider), HTTPStatus: http.StatusServiceUnavailable}
}

func absoluteAffinityUnavailableError(authID string, deleted bool, cause error) *Error {
	if deleted {
		return &Error{Code: "session_absolute_credential_deleted", Message: fmt.Sprintf("absolute session affinity is bound to credential %q, but that credential no longer exists; refusing failover", authID), HTTPStatus: http.StatusGone}
	}
	message := fmt.Sprintf("absolute session affinity is bound to credential %q, but it is unavailable; refusing failover", authID)
	if cause != nil {
		message += ": " + cause.Error()
	}
	return &Error{Code: "session_absolute_auth_unavailable", Message: message, HTTPStatus: http.StatusServiceUnavailable}
}

func (s *SessionAffinitySelector) pickLCP(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth, entry *log.Entry, reservation **weightedReservation) (*Auth, bool, error) {
	if s == nil || s.matcher == nil {
		return nil, false, nil
	}
	namespace := lcpAffinityNamespace(provider, model, opts.Metadata)
	if namespace == "" {
		return nil, false, nil
	}
	turns := cliproxysession.ExtractCanonicalTurns(opts.SourceFormat, opts.OriginalRequest)
	if len(turns) == 0 {
		return nil, false, nil
	}
	fingerprints, minPrefixLength, tailFingerprints, envDigest := s.matcher.PrepareExt(turns)
	if len(fingerprints) == 0 || minPrefixLength <= 0 || minPrefixLength > len(fingerprints) {
		return nil, false, nil
	}
	if opts.Metadata != nil {
		opts.Metadata[cliproxyexecutor.LCPFingerprintMetadataKey] = fingerprints
		opts.Metadata[cliproxyexecutor.LCPMinPrefixLengthMetadataKey] = minPrefixLength
		opts.Metadata[cliproxyexecutor.LCPTailFingerprintsMetadataKey] = tailFingerprints
		opts.Metadata[cliproxyexecutor.LCPEnvironmentDigestMetadataKey] = envDigest
	}

	availabilityCandidates := auths
	if _, weighted := s.fallback.(*WeightedRoundRobinSelector); weighted {
		availabilityCandidates = positiveWeightAuths(auths)
	}
	now := time.Now()
	available, errAvailable := getSelectorAvailableAuthsAcrossPriorities(ctx, availabilityCandidates, provider, model, now)
	if errAvailable != nil && !s.rebindOnNever {
		return nil, true, errAvailable
	}

	var preservedAuthID string
	var preservedCacheKey string
	if match, ok := s.matcher.MatchFingerprintsWithContext(namespace, fingerprints, tailFingerprints, envDigest, minPrefixLength); ok {
		for _, auth := range available {
			if auth == nil || auth.ID != match.AuthID {
				continue
			}
			if match.SessionID != "" {
				opts.Metadata[cliproxyexecutor.LCPAffinitySessionIDMetadataKey] = match.SessionID
				opts.Metadata[cliproxyexecutor.CanonicalSessionIDMetadataKey] = match.SessionID
			}
			if match.ParentSessionID != "" {
				opts.Metadata[cliproxyexecutor.ParentSessionIDMetadataKey] = match.ParentSessionID
			} else if opts.Metadata != nil {
				delete(opts.Metadata, cliproxyexecutor.ParentSessionIDMetadataKey)
			}
			if match.AccessNumber > 0 && opts.Metadata != nil {
				opts.Metadata[cliproxyexecutor.LCPAccessGenerationMetadataKey] = match.AccessNumber
			}
			if match.IsFork {
				if opts.Metadata != nil {
					opts.Metadata[cliproxyexecutor.IsForkMetadataKey] = true
					delete(opts.Metadata, cliproxyexecutor.IsCompactionMetadataKey)
					opts.Metadata[cliproxyexecutor.NodeKindMetadataKey] = "fork"
				}
				entry.Infof("session-affinity: LCP fork hit | session=%s parent=%s prefix=%d auth=%s provider=%s model=%s", truncateSessionID(match.SessionID), truncateSessionID(match.ParentSessionID), match.PrefixLength, auth.ID, provider, model)
			} else if match.IsCompaction {
				if opts.Metadata != nil {
					opts.Metadata[cliproxyexecutor.IsCompactionMetadataKey] = true
					delete(opts.Metadata, cliproxyexecutor.IsForkMetadataKey)
					opts.Metadata[cliproxyexecutor.NodeKindMetadataKey] = "compaction"
				}
				entry.Infof("session-affinity: LCP compaction hit | session=%s parent=%s prefix=%d auth=%s provider=%s model=%s", truncateSessionID(match.SessionID), truncateSessionID(match.ParentSessionID), match.PrefixLength, auth.ID, provider, model)
			} else {
				if opts.Metadata != nil {
					delete(opts.Metadata, cliproxyexecutor.IsForkMetadataKey)
					delete(opts.Metadata, cliproxyexecutor.IsCompactionMetadataKey)
					delete(opts.Metadata, cliproxyexecutor.NodeKindMetadataKey)
				}
				entry.Infof("session-affinity: LCP cache hit | session=%s prefix=%d auth=%s provider=%s model=%s", truncateSessionID(match.SessionID), match.PrefixLength, auth.ID, provider, model)
			}
			if !s.cache.Touch(namespace+"::"+match.SessionID, match.AuthID) && match.ParentSessionID != "" {
				if id, at, requestID, ok := s.cache.LookupBinding(namespace + "::" + match.ParentSessionID); ok && id == match.AuthID {
					s.cache.setAliases(match.AuthID, sessionBinding{boundAt: at, requestID: requestID}, namespace+"::"+match.SessionID)
				}
			}
			captureAffinityBinding(ctx, s.cache, namespace+"::"+match.SessionID)
			captureAffinity(ctx, routing.AffinityKept, match.AuthID)
			captureAffinityRules(ctx, available)
			picked, errPick := s.pickWithAffinityReservation(ctx, provider, model, opts, available, auth, reservation)
			return picked, true, errPick
		}
		if !match.IsFork && s.rebindOnNever {
			if bindRes := s.matcher.BindFingerprintsWithContext(namespace, fingerprints, tailFingerprints, envDigest, minPrefixLength, match.AuthID); bindRes.SessionID != "" {
				opts.Metadata[cliproxyexecutor.LCPAffinitySessionIDMetadataKey] = bindRes.SessionID
				opts.Metadata[cliproxyexecutor.CanonicalSessionIDMetadataKey] = bindRes.SessionID
				if bindRes.ParentSessionID != "" {
					opts.Metadata[cliproxyexecutor.ParentSessionIDMetadataKey] = bindRes.ParentSessionID
				} else if opts.Metadata != nil {
					delete(opts.Metadata, cliproxyexecutor.ParentSessionIDMetadataKey)
				}
				if bindRes.AccessNumber > 0 && opts.Metadata != nil {
					opts.Metadata[cliproxyexecutor.LCPAccessGenerationMetadataKey] = bindRes.AccessNumber
				}
				if bindRes.IsCompaction {
					if opts.Metadata != nil {
						opts.Metadata[cliproxyexecutor.IsCompactionMetadataKey] = true
						delete(opts.Metadata, cliproxyexecutor.IsForkMetadataKey)
						opts.Metadata[cliproxyexecutor.NodeKindMetadataKey] = "compaction"
					}
				} else if opts.Metadata != nil {
					delete(opts.Metadata, cliproxyexecutor.IsForkMetadataKey)
					delete(opts.Metadata, cliproxyexecutor.IsCompactionMetadataKey)
					delete(opts.Metadata, cliproxyexecutor.NodeKindMetadataKey)
				}
			}
			errBound := s.unavailableBoundAuthError(ctx, availabilityCandidates, model, match.AuthID, now)
			entry.Infof("session-affinity: LCP cache hit but bound auth unavailable, refusing failover | session=%s bound_auth=%s code=%s provider=%s model=%s", truncateSessionID(match.SessionID), match.AuthID, errBound.Code, provider, model)
			return nil, true, errBound
		}
		captureAffinityBinding(ctx, s.cache, namespace+"::"+match.SessionID)
		captureAffinity(ctx, routing.AffinityBroken, match.AuthID)
		if !match.IsFork && s.shouldPreserveBindingWhenUnavailable(ctx, availabilityCandidates, model, match.AuthID, now) {
			preservedAuthID = match.AuthID
			preservedCacheKey = namespace + "::" + match.SessionID
		}
	}

	if errAvailable != nil {
		return nil, true, errAvailable
	}
	auth, errPick := s.pickFallback(ctx, provider, model, opts, available, reservation)
	if errPick != nil {
		return nil, true, errPick
	}
	if auth == nil {
		return nil, true, &Error{Code: "auth_not_found", Message: "selector returned no auth"}
	}
	bindAuthID := auth.ID
	if preservedAuthID != "" {
		bindAuthID = preservedAuthID
		captureAffinity(ctx, routing.AffinityHeld, preservedAuthID)
	} else if capture, ok := ctx.Value(routingCaptureKey{}).(*routingCapture); ok && capture.trace.Affinity.State == routing.AffinityNone {
		captureAffinity(ctx, routing.AffinityNew, "")
	}
	if bindRes := s.matcher.BindFingerprintsWithContext(namespace, fingerprints, tailFingerprints, envDigest, minPrefixLength, bindAuthID); bindRes.SessionID != "" {
		keys := []string{namespace + "::" + bindRes.SessionID}
		if preservedCacheKey != "" {
			keys = append(keys, preservedCacheKey)
		}
		s.cache.setAliases(bindAuthID, sessionBinding{boundAt: now, requestID: coreusage.ProxyRequestIDFromContext(ctx)}, keys...)
		opts.Metadata[cliproxyexecutor.LCPAffinitySessionIDMetadataKey] = bindRes.SessionID
		opts.Metadata[cliproxyexecutor.CanonicalSessionIDMetadataKey] = bindRes.SessionID
		if bindRes.ParentSessionID != "" {
			opts.Metadata[cliproxyexecutor.ParentSessionIDMetadataKey] = bindRes.ParentSessionID
		} else if opts.Metadata != nil {
			delete(opts.Metadata, cliproxyexecutor.ParentSessionIDMetadataKey)
		}
		if bindRes.AccessNumber > 0 && opts.Metadata != nil {
			opts.Metadata[cliproxyexecutor.LCPAccessGenerationMetadataKey] = bindRes.AccessNumber
		}
		if preservedAuthID != "" {
			if bindRes.IsCompaction {
				if opts.Metadata != nil {
					opts.Metadata[cliproxyexecutor.IsCompactionMetadataKey] = true
					delete(opts.Metadata, cliproxyexecutor.IsForkMetadataKey)
					opts.Metadata[cliproxyexecutor.NodeKindMetadataKey] = "compaction"
				}
			} else if opts.Metadata != nil {
				delete(opts.Metadata, cliproxyexecutor.IsForkMetadataKey)
				delete(opts.Metadata, cliproxyexecutor.IsCompactionMetadataKey)
				delete(opts.Metadata, cliproxyexecutor.NodeKindMetadataKey)
			}
			entry.Infof("session-affinity: LCP cache hit but auth transiently unavailable, failover without rebinding | session=%s bound_auth=%s failover_auth=%s provider=%s model=%s", truncateSessionID(bindRes.SessionID), preservedAuthID, auth.ID, provider, model)
		} else if bindRes.IsFork {
			if opts.Metadata != nil {
				opts.Metadata[cliproxyexecutor.IsForkMetadataKey] = true
				delete(opts.Metadata, cliproxyexecutor.IsCompactionMetadataKey)
				opts.Metadata[cliproxyexecutor.NodeKindMetadataKey] = "fork"
			}
			entry.Infof("session-affinity: LCP fork bound to new auth | session=%s parent=%s auth=%s provider=%s model=%s", truncateSessionID(bindRes.SessionID), truncateSessionID(bindRes.ParentSessionID), auth.ID, provider, model)
		} else if bindRes.IsCompaction {
			if opts.Metadata != nil {
				opts.Metadata[cliproxyexecutor.IsCompactionMetadataKey] = true
				delete(opts.Metadata, cliproxyexecutor.IsForkMetadataKey)
				opts.Metadata[cliproxyexecutor.NodeKindMetadataKey] = "compaction"
			}
			entry.Infof("session-affinity: LCP compaction bound to new auth | session=%s parent=%s auth=%s provider=%s model=%s", truncateSessionID(bindRes.SessionID), truncateSessionID(bindRes.ParentSessionID), auth.ID, provider, model)
		} else {
			if opts.Metadata != nil {
				delete(opts.Metadata, cliproxyexecutor.IsForkMetadataKey)
				delete(opts.Metadata, cliproxyexecutor.IsCompactionMetadataKey)
				delete(opts.Metadata, cliproxyexecutor.NodeKindMetadataKey)
			}
			entry.Infof("session-affinity: LCP cache miss, new binding | session=%s auth=%s provider=%s model=%s", truncateSessionID(bindRes.SessionID), auth.ID, provider, model)
		}
	}
	return auth, true, nil
}

func canonicalLCPProvider(provider string) string {
	provider = strings.ToLower(strings.TrimSpace(provider))
	switch provider {
	case "google", "gemini":
		return "gemini"
	case "codex", "openai":
		return "openai"
	case "claude", "kiro", "anthropic":
		return "claude"
	case "devin":
		return "devin"
	default:
		return provider
	}
}

func lcpAffinityNamespace(provider, model string, metadata map[string]any) string {
	provider = canonicalLCPProvider(provider)
	model = canonicalModelKey(model)
	callerScope := sessionMetadataString(metadata, cliproxyexecutor.CallerScopeMetadataKey)
	if provider == "" || callerScope == "" {
		return ""
	}
	return strings.Join([]string{"lcp:v1", provider, model, callerScope}, "::")
}

func parseLCPNamespace(ns string) (provider, model, callerScope string, ok bool) {
	if !strings.HasPrefix(ns, "lcp:v1::") {
		return "", "", "", false
	}
	rest := strings.TrimPrefix(ns, "lcp:v1::")
	nsProvider, rest, found := strings.Cut(rest, "::")
	if !found {
		return "", "", "", false
	}
	lastIdx := strings.LastIndex(rest, "::")
	if lastIdx < 0 {
		return nsProvider, rest, "", true
	}
	nsModel := rest[:lastIdx]
	nsCallerScope := rest[lastIdx+2:]
	return nsProvider, nsModel, nsCallerScope, true
}

func lcpFingerprintsFromMetadata(metadata map[string]any) ([]string, int) {
	if metadata == nil {
		return nil, 0
	}
	rawFingerprints, ok := metadata[cliproxyexecutor.LCPFingerprintMetadataKey]
	if !ok || rawFingerprints == nil {
		return nil, 0
	}
	var fingerprints []string
	switch v := rawFingerprints.(type) {
	case []string:
		fingerprints = v
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok && s != "" {
				fingerprints = append(fingerprints, s)
			}
		}
	}
	minPrefixLength, _ := metadata[cliproxyexecutor.LCPMinPrefixLengthMetadataKey].(int)
	return fingerprints, minPrefixLength
}

func sessionMetadataString(metadata map[string]any, key string) string {
	if metadata == nil {
		return ""
	}
	value, ok := metadata[key].(string)
	if !ok {
		return ""
	}
	return strings.TrimSpace(value)
}

func selectorLogEntry(ctx context.Context) *log.Entry {
	if ctx == nil {
		return log.NewEntry(log.StandardLogger())
	}
	if reqID := logging.GetRequestID(ctx); reqID != "" {
		return log.WithField("request_id", reqID)
	}
	return log.NewEntry(log.StandardLogger())
}

// truncateSessionID shortens session ID for logging (first 8 chars + "...")
func truncateSessionID(id string) string {
	if len(id) <= 20 {
		return id
	}
	return id[:8] + "..."
}

// Stop releases resources held by the selector.
func (s *SessionAffinitySelector) Stop() {
	if s == nil {
		return
	}
	if s.cache != nil {
		s.cache.Stop()
	}
	if s.absoluteCache != nil {
		s.absoluteCache.Stop()
	}
	if s.matcher != nil {
		s.matcher.Stop()
	}
}

// InvalidateAuth removes all session bindings for a specific auth.
// Called when an auth becomes rate-limited or unavailable.
func (s *SessionAffinitySelector) InvalidateAuth(authID string) {
	if s == nil {
		return
	}
	if s.cache != nil {
		s.cache.InvalidateAuth(authID)
	}
	if s.matcher != nil {
		s.matcher.InvalidateAuth(authID)
	}
}

// ForgetAuth forwards permanent credential removal to the fallback selector so
// weighted round-robin accounting can prune deregistered credentials without
// disturbing credits of transiently excluded credentials.
func (s *SessionAffinitySelector) ForgetAuth(authID string) {
	s.ForgetAuthUpTo(authID, ^uint64(0), ^uint64(0))
}

// ForgetAuthUpTo forwards epoch-gated permanent credential removal to the fallback selector
// so delayed removals never evict a newly re-registered credential with the same ID.
func (s *SessionAffinitySelector) ForgetAuthUpTo(authID string, maxEpoch, maxGen uint64) {
	if s == nil || authID == "" {
		return
	}
	if epochForgetter, ok := s.fallback.(interface {
		ForgetAuthUpTo(string, uint64, uint64)
	}); ok && epochForgetter != nil {
		epochForgetter.ForgetAuthUpTo(authID, maxEpoch, maxGen)
		return
	}
	if forgetter, ok := s.fallback.(interface{ ForgetAuth(string) }); ok && forgetter != nil {
		forgetter.ForgetAuth(authID)
	}
}

// LookupAffinity observes the current session affinity binding without side effects.
// It never selects a credential, creates a binding, rebinds, or refreshes TTL.
// Optional authFilters allow callers (such as Manager) to exclude credentials that do not match the requested provider.
func (s *SessionAffinitySelector) LookupAffinity(provider, model, sessionID string, authFilters ...func(authID string) bool) (string, string) {
	if s == nil || s.cache == nil {
		return "", "unsupported"
	}
	provider = strings.TrimSpace(provider)
	model = strings.TrimSpace(model)
	sessionID = strings.TrimSpace(sessionID)
	if provider == "" || model == "" || sessionID == "" {
		return "", "unbound"
	}

	var authFilter func(authID string) bool
	if len(authFilters) > 0 {
		authFilter = authFilters[0]
	}

	modelKey := canonicalModelKey(model)
	if modelKey == "" {
		modelKey = model
	}

	providers := []string{provider}
	if provider != "mixed" {
		providers = append(providers, "mixed")
	}

	candidatePrefixes := cliproxysession.CandidateSessionPrefixes
	hasKnownPrefix := false
	for _, p := range candidatePrefixes {
		if strings.HasPrefix(sessionID, p) {
			hasKnownPrefix = true
			break
		}
	}

	var candidates []string
	if hasKnownPrefix {
		candidates = []string{sessionID}
	} else {
		candidates = make([]string, 0, len(candidatePrefixes)+1)
		candidates = append(candidates, sessionID)
		for _, p := range candidatePrefixes {
			candidates = append(candidates, p+sessionID)
		}
	}

	foundAuths := make(map[string]struct{})
	for _, candProvider := range providers {
		for _, cand := range candidates {
			bounded := cliproxysession.BoundSessionIdentity(cand)
			key := candProvider + "::" + bounded + "::" + modelKey
			if authID, ok := s.cache.Get(key); ok && authID != "" {
				if authFilter != nil && !authFilter(authID) {
					continue
				}
				foundAuths[authID] = struct{}{}
			}
		}
	}

	if s.matcher != nil {
		for _, cand := range candidates {
			if authIDs, ns, ok := s.matcher.LookupSession(cand); ok && len(authIDs) > 0 {
				nsProvider, nsModel, _, okParse := parseLCPNamespace(ns)
				matchesNS := true
				if okParse {
					reqProvider := canonicalLCPProvider(provider)
					canonicalNSProvider := canonicalLCPProvider(nsProvider)
					if (provider != "mixed" && nsProvider != "mixed" && canonicalNSProvider != reqProvider) ||
						(modelKey != "" && nsModel != modelKey) {
						matchesNS = false
					}
				}
				if matchesNS {
					for _, aID := range authIDs {
						if authFilter != nil && !authFilter(aID) {
							continue
						}
						foundAuths[aID] = struct{}{}
					}
				}
			}
		}
	}

	if len(foundAuths) == 0 {
		return "", "unbound"
	}
	if len(foundAuths) > 1 {
		return "", "ambiguous"
	}
	for authID := range foundAuths {
		return authID, "bound"
	}
	return "", "unbound"
}

// OnResult handles session affinity binding or release based on execution outcome.
func (s *SessionAffinitySelector) OnResult(res Result) {
	if s == nil || res.AuthID == "" {
		return
	}
	if key, _ := res.Options.Metadata[cliproxyexecutor.AbsoluteSessionAffinityMetadataKey].(string); key != "" {
		// Bindings never move once written; failed results leave a staged binding unwritten.
		if !res.Success || s.absoluteCache == nil {
			return
		}
		if p, ok := res.Options.Metadata[absolutePendingBindingMetadataKey].(pendingAbsoluteBinding); ok && p.authID == res.AuthID {
			if _, _, bound := s.lookupAbsolute(p.key, p.fallbackKey); !bound {
				keys := []string{p.key}
				if p.fallbackKey != "" {
					keys = append(keys, p.fallbackKey)
				}
				s.absoluteCache.setAliases(p.authID, p.binding, keys...)
				return
			}
		}
		s.absoluteCache.Touch(key, res.AuthID)
		return
	}

	explicitID, explicitFallbackID := extractExplicitSessionIDs(res.Options.Headers, res.Options.OriginalRequest, res.Options.Metadata)
	if explicitID != "" {
		explicitID = cliproxysession.BoundSessionIdentity(explicitID)
		if explicitFallbackID != "" {
			explicitFallbackID = cliproxysession.BoundSessionIdentity(explicitFallbackID)
		}
	}
	ns := res.Provider
	if raw, ok := res.Options.Metadata[cliproxyexecutor.SessionAffinityProviderMetadataKey].(string); ok && raw != "" {
		ns = raw
	}
	nsModel := canonicalModelKey(res.Model)
	if raw, ok := res.Options.Metadata[cliproxyexecutor.SessionAffinityModelMetadataKey].(string); ok && raw != "" {
		nsModel = canonicalModelKey(raw)
	}

	if res.Error != nil && shouldSkipCredentialCooldown(res.Error) {
		// Request-scoped or caller-attributed failures are not evidence that the
		// selected credential is unhealthy, so preserve both explicit and LCP bindings.
		return
	}
	if !res.Success && (s.rebindOnNever || (s.rebindOnQuotaOnly && !shouldRebindSessionAffinityOnError(res.Error))) {
		// Under session-affinity-rebind-on: never (or quota on transient failures),
		// keep the session bound to its original credential.
		return
	}

	// LCP bindings are independent from explicit harness bindings. A successful
	// extension is recorded as a new sequence while credential-attributed failures
	// only remove the exact sequence that was attempted.
	if explicitID == "" && s.matcher != nil {
		if namespace := lcpAffinityNamespace(ns, nsModel, res.Options.Metadata); namespace != "" {
			fingerprints, minPrefixLength := lcpFingerprintsFromMetadata(res.Options.Metadata)
			tailFingerprints, _ := res.Options.Metadata[cliproxyexecutor.LCPTailFingerprintsMetadataKey].([]string)
			envDigest, _ := res.Options.Metadata[cliproxyexecutor.LCPEnvironmentDigestMetadataKey].(string)
			if len(fingerprints) == 0 {
				turns := cliproxysession.ExtractCanonicalTurns(res.Options.SourceFormat, res.Options.OriginalRequest)
				fingerprints, minPrefixLength, tailFingerprints, envDigest = s.matcher.PrepareExt(turns)
			}
			if len(fingerprints) > 0 && minPrefixLength > 0 && minPrefixLength <= len(fingerprints) {
				if res.Success {
					s.matcher.TouchFingerprintsWithContext(namespace, fingerprints, tailFingerprints, envDigest, minPrefixLength, res.AuthID)
				} else {
					var generation uint64
					if res.Options.Metadata != nil {
						if gen, ok := res.Options.Metadata[cliproxyexecutor.LCPAccessGenerationMetadataKey].(uint64); ok {
							generation = gen
						}
					}
					if !s.matcher.RemoveFingerprintsBefore(namespace, fingerprints, res.AuthID, generation) && res.Options.Metadata != nil {
						isFork, _ := res.Options.Metadata[cliproxyexecutor.IsForkMetadataKey].(bool)
						if !isFork {
							if lcpSessionID := sessionMetadataString(res.Options.Metadata, cliproxyexecutor.LCPAffinitySessionIDMetadataKey); lcpSessionID != "" {
								s.matcher.RemoveSessionBefore(namespace, lcpSessionID, res.AuthID, generation)
							}
						}
					}
				}
			}
		}
	}

	if s.cache == nil {
		return
	}
	if explicitID == "" && s.matcher != nil && res.Options.Metadata != nil {
		if _, isLCP := res.Options.Metadata[cliproxyexecutor.LCPAffinitySessionIDMetadataKey]; isLCP {
			return
		}
	}
	primaryID, fallbackID := explicitID, explicitFallbackID
	if primaryID == "" {
		primaryID, fallbackID = extractSessionIDs(res.Options.Headers, res.Options.OriginalRequest, res.Options.Metadata)
	}
	if primaryID == "" && fallbackID == "" {
		return
	}
	if primaryID != "" {
		primaryID = cliproxysession.BoundSessionIdentity(primaryID)
	}
	if fallbackID != "" {
		fallbackID = cliproxysession.BoundSessionIdentity(fallbackID)
	}

	cacheKey := ns + "::" + primaryID + "::" + nsModel
	isFork, _ := res.Options.Metadata[cliproxyexecutor.IsForkMetadataKey].(bool)
	var fallbackKey string
	if fallbackID != "" && fallbackID != primaryID && !isSubagentSession(primaryID, fallbackID) && !isFork {
		fallbackKey = ns + "::" + fallbackID + "::" + nsModel
	}
	if res.Success {
		s.cache.Touch(cacheKey, res.AuthID)
		if fallbackKey != "" {
			s.cache.Touch(fallbackKey, res.AuthID)
		}
		return
	}

	s.cache.CompareAndDelete(cacheKey, res.AuthID)
	if fallbackKey != "" {
		s.cache.CompareAndDelete(fallbackKey, res.AuthID)
	}
}

func (s *SessionAffinitySelector) boundAuthForRequest(providers []string, model string, opts cliproxyexecutor.Options) (string, bool) {
	if s == nil {
		return "", false
	}
	modelKey := canonicalModelKey(model)
	candidateProviders := make([]string, 0, len(providers)+1)
	candidateProviders = append(candidateProviders, "mixed")
	for _, p := range providers {
		p = strings.TrimSpace(p)
		if p != "" && p != "mixed" {
			candidateProviders = append(candidateProviders, p)
		}
	}

	explicitID, explicitFallbackID := extractExplicitSessionIDs(opts.Headers, opts.OriginalRequest, opts.Metadata)
	if explicitID == "" && s.matcher != nil {
		turns := cliproxysession.ExtractCanonicalTurns(opts.SourceFormat, opts.OriginalRequest)
		if len(turns) > 0 {
			fingerprints, minPrefixLength, tailFingerprints, envDigest := s.matcher.PrepareExt(turns)
			if len(fingerprints) > 0 && minPrefixLength > 0 && minPrefixLength <= len(fingerprints) {
				for _, candProvider := range candidateProviders {
					if namespace := lcpAffinityNamespace(candProvider, model, opts.Metadata); namespace != "" {
						if match, ok := s.matcher.MatchFingerprintsWithContext(namespace, fingerprints, tailFingerprints, envDigest, minPrefixLength); ok && !match.IsFork && match.AuthID != "" {
							return match.AuthID, true
						}
					}
				}
			}
		}
	}

	if s.cache == nil {
		return "", false
	}
	primaryID, fallbackID := explicitID, explicitFallbackID
	if primaryID == "" {
		primaryID, fallbackID = extractSessionIDs(opts.Headers, opts.OriginalRequest, opts.Metadata)
	}
	if primaryID != "" {
		primaryID = cliproxysession.BoundSessionIdentity(primaryID)
	}
	if fallbackID != "" {
		fallbackID = cliproxysession.BoundSessionIdentity(fallbackID)
	}
	isFork := false
	if opts.Metadata != nil {
		if forkFlag, ok := opts.Metadata[cliproxyexecutor.IsForkMetadataKey].(bool); ok && forkFlag {
			isFork = true
		}
	}
	isSubagent := !isFork && isSubagentSession(primaryID, fallbackID)

	if primaryID != "" {
		for _, candProvider := range candidateProviders {
			if authID, ok := s.cache.Get(candProvider + "::" + primaryID + "::" + modelKey); ok && authID != "" {
				return authID, true
			}
		}
	}
	if fallbackID != "" && fallbackID != primaryID && !isSubagent && !isFork {
		for _, candProvider := range candidateProviders {
			if authID, ok := s.cache.Get(candProvider + "::" + fallbackID + "::" + modelKey); ok && authID != "" {
				return authID, true
			}
		}
	}
	return "", false
}

func (s *SessionAffinitySelector) strictForOptions(opts cliproxyexecutor.Options) bool {
	if s == nil || s.rebindOnNever {
		return s != nil && s.rebindOnNever
	}
	key, _ := opts.Metadata[cliproxyexecutor.AbsoluteSessionAffinityMetadataKey].(string)
	return key != ""
}

// isGuardianRequest deliberately matches the header, not the configurable review model.
func isGuardianRequest(headers http.Header) bool {
	for key, values := range headers {
		if strings.EqualFold(key, "X-Openai-Subagent") && len(values) > 0 {
			return strings.EqualFold(strings.TrimSpace(values[0]), "guardian")
		}
	}
	return false
}

// normalizedSessionCandidate validates an explicit client-provided session signal.
// It keeps opaque printable IDs intact while rejecting values that are unsafe or
// implausibly large for routing keys and logs.
func normalizedSessionCandidate(raw string) string {
	return cliproxysession.NormalizeExplicitID(raw)
}

func isSubagentSession(primaryID, fallbackID string) bool {
	if strings.Contains(primaryID, ":agent:") {
		return true
	}
	if fallbackID == "" || primaryID == "" || primaryID == fallbackID {
		return false
	}
	return isHierarchyParent(primaryID, fallbackID)
}

// CanonicalSessionID resolves the single authoritative session identity from request options and metadata.
func CanonicalSessionID(headers http.Header, payload []byte, metadata map[string]any) string {
	if explicitID, _ := extractExplicitSessionIDs(headers, payload, metadata); explicitID != "" {
		return cliproxysession.BoundSessionIdentity(explicitID)
	}
	if metadata != nil {
		if canonicalID, ok := metadata[cliproxyexecutor.CanonicalSessionIDMetadataKey].(string); ok && strings.TrimSpace(canonicalID) != "" {
			return cliproxysession.BoundSessionIdentity(strings.TrimSpace(canonicalID))
		}
		if lcpID, ok := metadata[cliproxyexecutor.LCPAffinitySessionIDMetadataKey].(string); ok && strings.TrimSpace(lcpID) != "" {
			return cliproxysession.BoundSessionIdentity(strings.TrimSpace(lcpID))
		}
	}
	return cliproxysession.BoundSessionIdentity(ExtractSessionID(headers, payload, metadata))
}

// ExtractSessionID extracts a session identifier from explicit client signals,
// then falls back to execution metadata, derived identity, and message history.
// Priority order:
//  1. X-Claude-Code-Session-Id
//  2. Claude Code metadata.user_id session
//  3. Session-Id / Session_id (Codex and compatible clients)
//  4. X-Session-ID
//  5. X-Session-Affinity (OpenCode)
//  6. X-Client-Request-Id (pi Responses)
//  7. session_id / sessionId
//  8. prompt_cache_key, with conversation / conversation.id as an alias
//  9. metadata.user_id and conversation_id legacy body fields
//  10. explicit execution session metadata
//  11. stable context-derived session identity
//  12. stable hash from initial message content
func ExtractSessionID(headers http.Header, payload []byte, metadata map[string]any) string {
	primary, _ := extractSessionIDs(headers, payload, metadata)
	return primary
}

func extractConversationAlias(payload []byte) string {
	if len(payload) == 0 {
		return ""
	}
	root := util.ParseGJSONBytesNoCopy(payload)
	conversation := root.Get("conversation")
	if !conversation.Exists() {
		req := root.Get("request")
		if req.Exists() && !root.Get("contents").Exists() {
			conversation = req.Get("conversation")
		}
	}
	if sid := normalizedSessionCandidate(conversation.Get("id").String()); sid != "" {
		return "conv:" + sid
	} else if conversation.Type == ojson.String {
		if sid := normalizedSessionCandidate(conversation.String()); sid != "" {
			return "conv:" + sid
		}
	}
	return ""
}

// extractExplicitSessionIDs returns only client- or execution-provided identities.
// LCP fallback must run after this function so explicit harness sessions remain authoritative.
func extractExplicitSessionIDs(headers http.Header, payload []byte, metadata map[string]any) (string, string) {
	info, ok := cliproxysession.ExtractSessionInfo(headers, payload, metadata)
	if !ok || info.ClientType == "lcp" {
		return "", ""
	}
	if metadata != nil {
		if info.IsFork {
			metadata[cliproxyexecutor.IsForkMetadataKey] = true
		}
		if info.ParentSessionID != "" {
			metadata[cliproxyexecutor.ParentSessionIDMetadataKey] = info.ParentSessionID
		}
	}
	fallback := info.ParentSessionID
	if fallback == "" && strings.HasPrefix(info.SessionID, "pck:") && len(payload) > 0 {
		fallback = extractConversationAlias(payload)
	}
	return info.SessionID, fallback
}

// extractSessionIDs returns (primaryID, fallbackID) for session affinity.
// fallbackID preserves an earlier binding when a stronger body identifier appears
// later, and lets callers bind both identifiers when both are present.
func extractSessionIDs(headers http.Header, payload []byte, metadata map[string]any) (string, string) {
	if primaryID, fallbackID := extractExplicitSessionIDs(headers, payload, metadata); primaryID != "" {
		return primaryID, fallbackID
	}
	if derivedID := normalizedSessionCandidate(cliproxysession.DerivedID(metadata)); derivedID != "" {
		return "derived:" + derivedID, ""
	}
	if len(payload) == 0 {
		return "", ""
	}
	return extractMessageHashIDs(payload)
}

func extractMessageHashIDs(payload []byte) (primaryID, fallbackID string) {
	var systemPrompt, firstUserMsg, firstAssistantMsg string

	// OpenAI/Claude messages format
	messages := ojson.GetBytesNoCopy(payload, "messages")
	if messages.Exists() && messages.IsArray() {
		messages.ForEach(func(_, msg ojson.Result) bool {
			role := msg.Get("role").String()
			content := extractMessageContent(msg.Get("content"))
			if content == "" {
				return true
			}

			switch role {
			case "system":
				if systemPrompt == "" {
					systemPrompt = truncateString(content, 100)
				}
			case "user":
				if firstUserMsg == "" {
					firstUserMsg = truncateString(content, 100)
				}
			case "assistant":
				if firstAssistantMsg == "" {
					firstAssistantMsg = truncateString(content, 100)
				}
			}

			if systemPrompt != "" && firstUserMsg != "" && firstAssistantMsg != "" {
				return false
			}
			return true
		})
	}

	// Claude API: top-level "system" field (array or string)
	if systemPrompt == "" {
		topSystem := ojson.GetBytesNoCopy(payload, "system")
		if topSystem.Exists() {
			if topSystem.IsArray() {
				topSystem.ForEach(func(_, part ojson.Result) bool {
					if text := part.Get("text").String(); text != "" && systemPrompt == "" {
						systemPrompt = truncateString(text, 100)
						return false
					}
					return true
				})
			} else if topSystem.Type == ojson.String {
				systemPrompt = truncateString(topSystem.String(), 100)
			}
		}
	}

	// Gemini format
	if systemPrompt == "" && firstUserMsg == "" {
		sysInstr := ojson.GetBytesNoCopy(payload, "systemInstruction.parts")
		if sysInstr.Exists() && sysInstr.IsArray() {
			sysInstr.ForEach(func(_, part ojson.Result) bool {
				if text := part.Get("text").String(); text != "" && systemPrompt == "" {
					systemPrompt = truncateString(text, 100)
					return false
				}
				return true
			})
		}

		contents := ojson.GetBytesNoCopy(payload, "contents")
		if contents.Exists() && contents.IsArray() {
			contents.ForEach(func(_, msg ojson.Result) bool {
				role := msg.Get("role").String()
				msg.Get("parts").ForEach(func(_, part ojson.Result) bool {
					text := part.Get("text").String()
					if text == "" {
						return true
					}
					switch role {
					case "user":
						if firstUserMsg == "" {
							firstUserMsg = truncateString(text, 100)
						}
					case "model":
						if firstAssistantMsg == "" {
							firstAssistantMsg = truncateString(text, 100)
						}
					}
					return false
				})
				if firstUserMsg != "" && firstAssistantMsg != "" {
					return false
				}
				return true
			})
		}
	}

	// OpenAI Responses API format (v1/responses)
	if systemPrompt == "" && firstUserMsg == "" {
		if instr := ojson.GetBytesNoCopy(payload, "instructions").String(); instr != "" {
			systemPrompt = truncateString(instr, 100)
		}

		input := ojson.GetBytesNoCopy(payload, "input")
		if input.Exists() && input.IsArray() {
			input.ForEach(func(_, item ojson.Result) bool {
				itemType := item.Get("type").String()
				if itemType == "reasoning" {
					return true
				}
				// Skip non-message typed items (function_call, function_call_output, etc.)
				// but allow items with no type that have a role (inline message format).
				if itemType != "" && itemType != "message" {
					return true
				}

				role := item.Get("role").String()
				if itemType == "" && role == "" {
					return true
				}

				// Handle both string content and array content (multimodal).
				content := item.Get("content")
				var text string
				if content.Type == ojson.String {
					text = content.String()
				} else {
					text = extractResponsesAPIContent(content)
				}
				if text == "" {
					return true
				}

				switch role {
				case "developer", "system":
					if systemPrompt == "" {
						systemPrompt = truncateString(text, 100)
					}
				case "user":
					if firstUserMsg == "" {
						firstUserMsg = truncateString(text, 100)
					}
				case "assistant":
					if firstAssistantMsg == "" {
						firstAssistantMsg = truncateString(text, 100)
					}
				}

				if firstUserMsg != "" && firstAssistantMsg != "" {
					return false
				}
				return true
			})
		}
	}

	if firstUserMsg == "" {
		return "", ""
	}

	shortHash := computeSessionHash(systemPrompt, firstUserMsg, "")
	if firstAssistantMsg == "" {
		return shortHash, ""
	}

	fullHash := computeSessionHash(systemPrompt, firstUserMsg, firstAssistantMsg)
	return fullHash, shortHash
}

func computeSessionHash(systemPrompt, userMsg, assistantMsg string) string {
	h := fnv.New64a()
	if systemPrompt != "" {
		h.Write([]byte("sys:" + systemPrompt + "\n"))
	}
	if userMsg != "" {
		h.Write([]byte("usr:" + userMsg + "\n"))
	}
	if assistantMsg != "" {
		h.Write([]byte("ast:" + assistantMsg + "\n"))
	}
	return fmt.Sprintf("msg:%016x", h.Sum64())
}

func truncateString(s string, maxLen int) string {
	if len(s) > maxLen {
		return s[:maxLen]
	}
	return s
}

// extractMessageContent extracts text content from a message content field.
// Handles both string content and array content (multimodal messages).
// For array content, extracts text from all text-type elements.
func extractMessageContent(content ojson.Result) string {
	// String content: "Hello world"
	if content.Type == ojson.String {
		return content.String()
	}

	// Array content: [{"type":"text","text":"Hello"},{"type":"image",...}]
	if content.IsArray() {
		var texts []string
		content.ForEach(func(_, part ojson.Result) bool {
			// Handle Claude format: {"type":"text","text":"content"}
			if part.Get("type").String() == "text" {
				if text := part.Get("text").String(); text != "" {
					texts = append(texts, text)
				}
			}
			// Handle OpenAI format: {"type":"text","text":"content"}
			// Same structure as Claude, already handled above
			return true
		})
		if len(texts) > 0 {
			return strings.Join(texts, " ")
		}
	}

	return ""
}

func extractResponsesAPIContent(content ojson.Result) string {
	if !content.IsArray() {
		return ""
	}
	var texts []string
	content.ForEach(func(_, part ojson.Result) bool {
		partType := part.Get("type").String()
		if partType == "input_text" || partType == "output_text" || partType == "text" {
			if text := part.Get("text").String(); text != "" {
				texts = append(texts, text)
			}
		}
		return true
	})
	if len(texts) > 0 {
		return strings.Join(texts, " ")
	}
	return ""
}

// extractSessionID is kept for backward compatibility.
// Deprecated: Use ExtractSessionID instead.
func extractSessionID(payload []byte) string {
	return ExtractSessionID(nil, payload, nil)
}
