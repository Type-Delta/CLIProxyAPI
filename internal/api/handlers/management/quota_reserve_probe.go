package management

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/MoeForge/moego/regexp"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// Quota-reserve probes read the same usage endpoints, with the same headers, as the
// CPAMC quota adapters. Matching requests share one quota cache entry, so a reserve
// check right after the quota page loaded costs no provider call. Bar IDs and
// remaining-percent math mirror the adapters so a reserve set on a rendered bar
// matches the bar evaluated here.
//
// Keep these headers in sync with web/management-center/src/utils/quota/constants.ts
// and the Z.ai / OpenCode Go / Kiro adapters.
var (
	quotaReserveClaudeHeaders = map[string]string{
		"User-Agent":     "claude-cli/2.1.280 (external, cli)",
		"Authorization":  "Bearer $TOKEN$",
		"Content-Type":   "application/json",
		"anthropic-beta": "oauth-2025-04-20",
	}
	quotaReserveCodexHeaders = map[string]string{
		"Authorization": "Bearer $TOKEN$",
		"Content-Type":  "application/json",
		"User-Agent":    "codex-tui/0.149.1 (Mac OS 26.5.2; arm64) iTerm.app/3.6.11 (codex-tui; 0.149.1)",
	}
	quotaReserveBearerJSONHeaders = map[string]string{
		"Authorization": "Bearer $TOKEN$",
		"Accept":        "application/json",
	}
	// Keep in sync with ANTIGRAVITY_REQUEST_HEADERS and ANTIGRAVITY_QUOTA_URLS in CPAMC.
	quotaReserveAntigravityHeaders = map[string]string{
		"Authorization": "Bearer $TOKEN$",
		"Content-Type":  "application/json",
		"User-Agent":    "antigravity/hub/2.23.0 darwin/arm64",
	}
	quotaReserveAntigravityURLs = []string{
		"https://daily-cloudcode-pa.googleapis.com/v1internal:retrieveUserQuotaSummary",
		"https://daily-cloudcode-pa.sandbox.googleapis.com/v1internal:retrieveUserQuotaSummary",
		"https://cloudcode-pa.googleapis.com/v1internal:retrieveUserQuotaSummary",
	}
	antigravityCodeAssistURL = "https://daily-cloudcode-pa.googleapis.com/v1internal:loadCodeAssist"
)

// QuotaReserveBars is the coreauth.QuotaReserveProber for supported providers.
func (h *Handler) QuotaReserveBars(ctx context.Context, auth *coreauth.Auth) ([]coreauth.QuotaReserveBar, error) {
	if h == nil || auth == nil {
		return nil, fmt.Errorf("quota reserve probe unavailable")
	}
	if isAntigravityQuotaReserveAuth(auth) {
		return h.antigravityQuotaReserveProbe(ctx, auth)
	}
	switch coreauth.QuotaRecoveryProviderForAuth(auth) {
	case "claude":
		body, err := h.quotaReserveFetch(ctx, auth, claudeUsageQuotaURL, quotaReserveClaudeHeaders)
		if err != nil {
			return nil, err
		}
		return claudeQuotaReserveBars(body)
	case "codex":
		headers := cloneStringMap(quotaReserveCodexHeaders)
		if accountID := codexQuotaReserveAccountID(auth); accountID != "" {
			headers["Chatgpt-Account-Id"] = accountID
		}
		body, err := h.quotaReserveFetch(ctx, auth, codexUsageQuotaURL, headers)
		if err != nil {
			return nil, err
		}
		return codexQuotaReserveBars(body)
	case "zai":
		body, err := h.quotaReserveFetch(ctx, auth, zaiUsageQuotaURL, quotaReserveBearerJSONHeaders)
		if err != nil {
			return nil, err
		}
		return zaiQuotaReserveBars(body)
	case "opencode-go":
		body, err := h.quotaReserveFetch(ctx, auth, opencodeGoUsageQuotaURL, quotaReserveBearerJSONHeaders)
		if err != nil {
			return nil, err
		}
		return opencodeGoQuotaReserveBars(body)
	case "kiro":
		body, err := h.quotaReserveFetch(ctx, auth, kiroQuotaReserveURL(auth), quotaReserveBearerJSONHeaders)
		if err != nil {
			return nil, err
		}
		return kiroQuotaReserveBars(body)
	case "opendesign":
		body, err := h.quotaReserveRequest(ctx, auth, http.MethodGet, opendesignQuotaURL(auth), opendesignQuotaHeaders(auth), "")
		if err != nil {
			return nil, err
		}
		return opendesignQuotaReserveBars(body)
	}
	return nil, fmt.Errorf("provider %q has no quota reserve probe", auth.Provider)
}

func (h *Handler) quotaReserveFetch(ctx context.Context, auth *coreauth.Auth, targetURL string, headers map[string]string) ([]byte, error) {
	return h.quotaReserveRequest(ctx, auth, http.MethodGet, targetURL, headers, "")
}

func (h *Handler) quotaReserveRequest(ctx context.Context, auth *coreauth.Auth, method, targetURL string, headers map[string]string, body string) ([]byte, error) {
	data, _, err := h.quotaReserveRequestWithObservedAt(ctx, auth, method, targetURL, headers, body)
	return data, err
}

func (h *Handler) quotaReserveRequestWithObservedAt(ctx context.Context, auth *coreauth.Auth, method, targetURL string, headers map[string]string, body string) ([]byte, time.Time, error) {
	return h.quotaReserveRequestWithMode(ctx, auth, method, targetURL, headers, body, false)
}

func (h *Handler) quotaReserveRequestWithMode(ctx context.Context, auth *coreauth.Auth, method, targetURL string, headers map[string]string, body string, background bool) ([]byte, time.Time, error) {
	parsedURL, errParse := url.Parse(targetURL)
	if errParse != nil || parsedURL.Host == "" {
		return nil, time.Time{}, fmt.Errorf("invalid usage URL")
	}
	if method == http.MethodGet && auth != nil && strings.EqualFold(auth.Provider, "claude") &&
		exactQuotaURL(parsedURL, claudeUsageQuotaURL) && body == "" {
		outcome, err := runUsageProbeResponse(ctx, h, auth, "Claude", targetURL, background)
		if err != nil {
			return nil, time.Time{}, err
		}
		return []byte(outcome.response.Body), outcome.cachedAt, nil
	}
	headers = cloneStringMap(headers)
	key := buildQuotaCacheKey(h, auth, method, parsedURL, "", headers, body)
	call := func(requestContext context.Context) quotaCallOutcome {
		return h.executeAPICall(requestContext, method, targetURL, "", auth, "", headers, body)
	}
	var outcome quotaCallOutcome
	if background {
		outcome = h.getQuotaCache().doBackground(ctx, key, call)
	} else {
		outcome = h.getQuotaCache().do(ctx, key, call)
	}
	if outcome.callerCanceled {
		return nil, time.Time{}, context.Canceled
	}
	if outcome.outerError != "" {
		return nil, time.Time{}, fmt.Errorf("usage request failed: %s", outcome.outerError)
	}
	if !outcome.successfulResponse() {
		return nil, time.Time{}, fmt.Errorf("usage request returned status %d", outcome.response.StatusCode)
	}
	observedAt := outcome.cachedAt
	if observedAt.IsZero() {
		observedAt = time.Now().UTC()
	}
	return []byte(outcome.response.Body), observedAt, nil
}

// applyQuotaReserveFromQuotaRead evaluates reserves from a management quota read so a
// quota-page refresh updates routing without waiting for the next request.
func (h *Handler) applyQuotaReserveFromQuotaRead(ctx context.Context, auth *coreauth.Auth, parsedURL *url.URL, body []byte) {
	if h == nil || h.authManager == nil || auth == nil || parsedURL == nil {
		return
	}
	var (
		bars []coreauth.QuotaReserveBar
		err  error
	)
	if isAntigravityQuotaReserveAuth(auth) {
		if !isAntigravityQuotaURL(parsedURL) {
			return
		}
		bars, err = antigravityQuotaReserveBars(body)
		if err == nil {
			h.authManager.ApplyQuotaReserveBarsWithContext(ctx, auth, bars)
		}
		return
	}
	switch coreauth.QuotaRecoveryProviderForAuth(auth) {
	case "claude":
		if !exactQuotaURL(parsedURL, claudeUsageQuotaURL, claudeResetGrantsQuotaURL) {
			return
		}
		bars, err = claudeQuotaReserveBars(body)
	case "codex":
		if !exactQuotaURL(parsedURL, codexUsageQuotaURL) {
			return
		}
		bars, err = codexQuotaReserveBars(body)
	case "zai":
		if !exactQuotaURL(parsedURL, zaiUsageQuotaURL) {
			return
		}
		bars, err = zaiQuotaReserveBars(body)
	case "opencode-go":
		if !exactQuotaURL(parsedURL, opencodeGoUsageQuotaURL) {
			return
		}
		bars, err = opencodeGoQuotaReserveBars(body)
	case "kiro":
		if parsedURL.Host == "" || !strings.HasSuffix(parsedURL.Path, "/getUsageLimits") {
			return
		}
		bars, err = kiroQuotaReserveBars(body)
	case "opendesign":
		if !exactQuotaURL(parsedURL, opendesignQuotaURL(auth)) {
			return
		}
		bars, err = opendesignQuotaReserveBars(body)
	default:
		return
	}
	if err == nil {
		h.authManager.ApplyQuotaReserveBarsWithContext(ctx, auth, bars)
	}
}

func cloneStringMap(values map[string]string) map[string]string {
	out := make(map[string]string, len(values))
	for key, value := range values {
		out[key] = value
	}
	return out
}

func clampRemaining(value float64) float64 {
	return math.Max(0, math.Min(100, value))
}

func quotaReserveResetFromValue(value ojson.Result) time.Time {
	if !value.Exists() || value.Type == ojson.Null {
		return time.Time{}
	}
	if value.Type == ojson.Number {
		number := value.Float()
		if number <= 0 {
			return time.Time{}
		}
		if number < 1e11 {
			return time.Unix(0, int64(number*float64(time.Second))).UTC()
		}
		return time.UnixMilli(int64(number)).UTC()
	}
	text := strings.TrimSpace(value.String())
	if text == "" {
		return time.Time{}
	}
	if parsed, err := time.Parse(time.RFC3339, text); err == nil {
		return parsed.UTC()
	}
	return time.Time{}
}

// claudeQuotaReserveBars mirrors buildClaudeQuotaWindows: one bar per named window
// plus the Fable weekly_scoped limit.
func claudeQuotaReserveBars(body []byte) ([]coreauth.QuotaReserveBar, error) {
	if !ojson.ValidBytes(body) {
		return nil, fmt.Errorf("decode Claude usage response: invalid JSON")
	}
	root := ojson.ParseBytes(body)
	var fable ojson.Result
	for _, limit := range root.Get("limits").Array() {
		if !isClaudeFableScope(limit.Get("kind").String(), limit.Get("scope.model.display_name").String()) ||
			limit.Get("percent").Type != ojson.Number {
			continue
		}
		if limit.Get("is_active").Bool() {
			fable = limit
			break
		}
		if !fable.Exists() {
			fable = limit
		}
	}
	windows := []struct{ key, id string }{
		{"five_hour", "five-hour"},
		{"seven_day", "seven-day"},
		{"seven_day_oauth_apps", "seven-day-oauth-apps"},
		{"seven_day_opus", "seven-day-opus"},
		{"seven_day_sonnet", "seven-day-sonnet"},
		{"seven_day_cowork", "seven-day-cowork"},
		{"iguana_necktie", "seven-day-fable"},
	}
	bars := make([]coreauth.QuotaReserveBar, 0, len(windows))
	for _, window := range windows {
		if window.key == "iguana_necktie" && (fable.Exists() || claudeHasLegacyCloudCreditWindow(body)) {
			continue
		}
		value := root.Get(window.key)
		utilization := value.Get("utilization")
		if !value.IsObject() || utilization.Type != ojson.Number {
			continue
		}
		bars = append(bars, coreauth.QuotaReserveBar{
			ID:               window.id,
			RemainingPercent: clampRemaining(100 - utilization.Float()),
			ResetAt:          quotaReserveResetFromValue(value.Get("resets_at")),
		})
	}
	if fable.Exists() {
		bars = append(bars, coreauth.QuotaReserveBar{
			ID:               "seven-day-fable",
			RemainingPercent: clampRemaining(100 - fable.Get("percent").Float()),
			ResetAt:          quotaReserveResetFromValue(fable.Get("resets_at")),
		})
	}
	return bars, nil
}

var quotaReserveNonAlnum = regexp.MustCompile(`[^a-z0-9]+`)

// codexQuotaReserveBars mirrors buildCodexQuotaWindows: five-hour and weekly or
// monthly bars for the standard, code-review, and each additional allowance.
func codexQuotaReserveBars(body []byte) ([]coreauth.QuotaReserveBar, error) {
	return codexQuotaReserveBarsAt(body, time.Now())
}

func codexQuotaReserveBarsAt(body []byte, observedAt time.Time) ([]coreauth.QuotaReserveBar, error) {
	if !ojson.ValidBytes(body) {
		return nil, fmt.Errorf("decode Codex usage response: invalid JSON")
	}
	root := ojson.ParseBytes(body)
	const fiveHourSeconds = 18000
	const weekSeconds = 604800
	const minMonthSeconds = 28 * 24 * 60 * 60
	const maxMonthSeconds = 31 * 24 * 60 * 60
	bars := make([]coreauth.QuotaReserveBar, 0, 6)

	seconds := func(window ojson.Result) (float64, bool) {
		value := firstQuotaField(window, "limit_window_seconds", "limitWindowSeconds")
		if value.Type != ojson.Number {
			return 0, false
		}
		return value.Float(), true
	}
	isMonthly := func(window ojson.Result) bool {
		value, ok := seconds(window)
		return ok && value >= minMonthSeconds && value <= maxMonthSeconds
	}
	// classify returns indexes into [primary, secondary] (-1 when absent),
	// matching CPAMC's pickClassifiedWindows including its order fallback.
	classify := func(limit ojson.Result) (windows [2]ojson.Result, fiveHour, weekly int) {
		windows = [2]ojson.Result{firstQuotaField(limit, "primary_window", "primaryWindow"), firstQuotaField(limit, "secondary_window", "secondaryWindow")}
		fiveHour, weekly = -1, -1
		for index, window := range windows {
			if !window.IsObject() {
				continue
			}
			value, ok := seconds(window)
			if ok && value == fiveHourSeconds && fiveHour < 0 {
				fiveHour = index
			} else if ok && (value == weekSeconds || isMonthly(window)) && weekly < 0 {
				weekly = index
			}
		}
		if fiveHour < 0 && windows[0].IsObject() && weekly != 0 {
			fiveHour = 0
		}
		if weekly < 0 && windows[1].IsObject() && fiveHour != 1 {
			weekly = 1
		}
		return windows, fiveHour, weekly
	}
	add := func(id string, window, limit ojson.Result) {
		if !window.IsObject() {
			return
		}
		used := firstQuotaField(window, "used_percent", "usedPercent")
		reset := quotaReserveResetFromValue(firstQuotaField(window, "reset_at", "resetAt"))
		if reset.IsZero() {
			if after := firstQuotaField(window, "reset_after_seconds", "resetAfterSeconds"); after.Type == ojson.Number && after.Float() >= 0 {
				reset = observedAt.Add(time.Duration(after.Float() * float64(time.Second))).UTC()
			}
		}
		remaining := 0.0
		if used.Type == ojson.Number {
			remaining = clampRemaining(100 - used.Float())
		} else {
			reached := firstQuotaField(limit, "limit_reached", "limitReached").Bool() || firstQuotaField(limit, "allowed").Type == ojson.False
			if !reached || reset.IsZero() {
				return
			}
		}
		bars = append(bars, coreauth.QuotaReserveBar{ID: id, RemainingPercent: remaining, ResetAt: reset})
	}
	family := func(limit ojson.Result, fiveHourID, weeklyID, monthlyID string) {
		if !limit.IsObject() {
			return
		}
		windows, fiveHour, weekly := classify(limit)
		if fiveHour >= 0 {
			add(fiveHourID, windows[fiveHour], limit)
		}
		if weekly >= 0 {
			if isMonthly(windows[weekly]) {
				add(monthlyID, windows[weekly], limit)
			} else {
				add(weeklyID, windows[weekly], limit)
			}
		}
	}
	family(firstQuotaField(root, "rate_limit", "rateLimit"), "five-hour", "weekly", "monthly")
	family(firstQuotaField(root, "code_review_rate_limit", "codeReviewRateLimit"), "code-review-five-hour", "code-review-weekly", "code-review-monthly")
	for index, item := range firstQuotaField(root, "additional_rate_limits", "additionalRateLimits").Array() {
		limit := firstQuotaField(item, "rate_limit", "rateLimit")
		if !limit.IsObject() {
			continue
		}
		name := strings.TrimSpace(firstQuotaField(item, "limit_name", "limitName").String())
		if name == "" {
			name = strings.TrimSpace(firstQuotaField(item, "metered_feature", "meteredFeature").String())
		}
		prefix := strings.Trim(quotaReserveNonAlnum.ReplaceAllString(strings.ToLower(name), "-"), "-")
		if prefix == "" {
			prefix = fmt.Sprintf("additional-%d", index+1)
		}
		family(limit,
			fmt.Sprintf("%s-five-hour-%d", prefix, index),
			fmt.Sprintf("%s-weekly-%d", prefix, index),
			fmt.Sprintf("%s-monthly-%d", prefix, index))
	}
	return bars, nil
}

// zaiQuotaReserveBars mirrors buildZaiQuotaWindows.
func zaiQuotaReserveBars(body []byte) ([]coreauth.QuotaReserveBar, error) {
	var response zaiQuotaResponse
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, fmt.Errorf("decode Z.ai quota response: %w", err)
	}
	if response.Code != http.StatusOK || !response.Success {
		return nil, fmt.Errorf("Z.ai quota response was unsuccessful")
	}
	bars := make([]coreauth.QuotaReserveBar, 0, len(response.Data.Limits))
	for index, limit := range response.Data.Limits {
		if limit.Percentage == nil {
			continue
		}
		id := fmt.Sprintf("zai-window-%d", index)
		switch limit.Unit {
		case 3:
			id = fmt.Sprintf("zai-hour-%d", limit.Number)
		case 6:
			id = fmt.Sprintf("zai-week-%d", limit.Number)
		}
		bar := coreauth.QuotaReserveBar{ID: id, RemainingPercent: clampRemaining(100 - *limit.Percentage)}
		if limit.NextResetTime > 0 {
			bar.ResetAt = time.UnixMilli(limit.NextResetTime).UTC()
		}
		bars = append(bars, bar)
	}
	return bars, nil
}

// opencodeGoQuotaReserveBars mirrors buildOpenCodeGoQuotaWindows; a non-ok status
// counts as exhausted.
func opencodeGoQuotaReserveBars(body []byte) ([]coreauth.QuotaReserveBar, error) {
	if !ojson.ValidBytes(body) {
		return nil, fmt.Errorf("decode OpenCode Go quota response: invalid JSON")
	}
	usage := ojson.GetBytes(body, "usage")
	bars := make([]coreauth.QuotaReserveBar, 0, 3)
	for _, key := range []string{"rolling", "weekly", "monthly"} {
		window := usage.Get(key)
		if !window.IsObject() {
			continue
		}
		percent := window.Get("percent")
		status := strings.ToLower(strings.TrimSpace(window.Get("status").String()))
		exhausted := status != "" && status != "ok"
		if percent.Type != ojson.Number && !exhausted {
			continue
		}
		remaining := clampRemaining(100 - percent.Float())
		if exhausted {
			remaining = 0
		}
		bars = append(bars, coreauth.QuotaReserveBar{
			ID:               "opencode-go-" + key,
			RemainingPercent: remaining,
			ResetAt:          quotaReserveResetFromValue(window.Get("resetsAt")),
		})
	}
	return bars, nil
}

// kiroQuotaReserveURL matches CPAMC's buildKiroUsageUrl, which always targets
// us-east-1 and adds profileArn when the credential has one.
func kiroQuotaReserveURL(auth *coreauth.Auth) string {
	parsed, _ := url.Parse("https://codewhisperer.us-east-1.amazonaws.com/getUsageLimits?origin=AI_EDITOR&resourceType=AGENTIC_REQUEST&isEmailRequired=true")
	if profileARN := kiroAuthValue(auth, "profile_arn"); profileARN != "" {
		query := parsed.Query()
		query.Set("profileArn", profileARN)
		parsed.RawQuery = query.Encode()
	}
	return parsed.String()
}

// kiroQuotaReserveBars mirrors parseKiroQuotaPayload and KiroQuotaBody's remaining percent.
func kiroQuotaReserveBars(body []byte) ([]coreauth.QuotaReserveBar, error) {
	if !ojson.ValidBytes(body) {
		return nil, fmt.Errorf("decode Kiro usage response: invalid JSON")
	}
	root := ojson.ParseBytes(body)
	rows := firstQuotaField(root, "usageBreakdownList", "UsageBreakdownList")
	if !rows.IsArray() {
		return nil, fmt.Errorf("Kiro usage response has no usage breakdown")
	}
	bars := make([]coreauth.QuotaReserveBar, 0)
	build := func(record ojson.Result, index int, trial bool) {
		used := firstQuotaField(record, "currentUsageWithPrecision", "currentUsage", "used")
		limit := firstQuotaField(record, "usageLimitWithPrecision", "usageLimit", "limit")
		if !used.Exists() && !limit.Exists() {
			return
		}
		if !limit.Exists() {
			return
		}
		resourceType := strings.TrimSpace(firstQuotaField(record, "resourceType", "displayName").String())
		if resourceType == "" {
			resourceType = "AGENTIC_REQUEST"
		}
		kind := "included"
		if trial {
			kind = "trial"
		}
		usage := math.Max(0, used.Float())
		total := math.Max(0, limit.Float())
		remaining := 0.0
		if total > 0 {
			remaining = clampRemaining((total - usage) / total * 100)
		} else if usage <= 0 {
			return
		}
		reset := firstQuotaField(record, "nextDateReset", "nextDateResetUnix")
		bars = append(bars, coreauth.QuotaReserveBar{
			ID:               fmt.Sprintf("kiro-%s-%s-%d", kind, strings.ToLower(resourceType), index),
			RemainingPercent: remaining,
			ResetAt:          quotaReserveResetFromValue(reset),
		})
	}
	for index, row := range rows.Array() {
		build(row, index, false)
		build(firstQuotaField(row, "freeTrialInfo", "FreeTrialInfo"), index, true)
	}
	return bars, nil
}

// codexQuotaReserveAccountID matches CPAMC's resolveCodexChatgptAccountId for the
// fields the auth-files listing exposes, with the stored account_id as a fallback.
func codexQuotaReserveAccountID(auth *coreauth.Auth) string {
	if auth == nil {
		return ""
	}
	for _, key := range []string{"chatgpt_account_id", "chatgptAccountId"} {
		if value, ok := auth.Metadata[key].(string); ok && strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
		if value := strings.TrimSpace(authAttribute(auth, key)); value != "" {
			return value
		}
	}
	if claims := extractCodexIDTokenClaims(auth); claims != nil {
		if value, ok := claims["chatgpt_account_id"].(string); ok {
			return strings.TrimSpace(value)
		}
	}
	value, _ := auth.Metadata["account_id"].(string)
	return strings.TrimSpace(value)
}

func isAntigravityQuotaReserveAuth(auth *coreauth.Auth) bool {
	return auth != nil && strings.EqualFold(strings.TrimSpace(auth.Provider), "antigravity")
}

// antigravityQuotaReserveProbe mirrors CPAMC's Antigravity quota read: hosts are tried
// in order and bars are merged until one response reports a Gemini pool, because the
// daily hosts can answer with a partial Claude/GPT-only summary.
func (h *Handler) antigravityQuotaReserveProbe(ctx context.Context, auth *coreauth.Auth) ([]coreauth.QuotaReserveBar, error) {
	bars, _, err := h.antigravityQuotaReserveProbeWithObservedAt(ctx, auth)
	return bars, err
}

func (h *Handler) antigravityQuotaReserveProbeWithObservedAt(ctx context.Context, auth *coreauth.Auth) ([]coreauth.QuotaReserveBar, time.Time, error) {
	return h.antigravityQuotaReserveProbeWithMode(ctx, auth, false)
}

func (h *Handler) antigravityQuotaReserveProbeWithMode(ctx context.Context, auth *coreauth.Auth, background bool) ([]coreauth.QuotaReserveBar, time.Time, error) {
	projectID := authProjectID(auth)
	if projectID == "" {
		return nil, time.Time{}, fmt.Errorf("antigravity credential has no project_id")
	}
	payload := ojson.NewDoc([]byte(`{}`))
	if errSet := payload.Set("project", projectID); errSet != nil {
		return nil, time.Time{}, fmt.Errorf("encode Antigravity quota request: %w", errSet)
	}
	requestBody := payload.String()
	var (
		bars       []coreauth.QuotaReserveBar
		seen       = make(map[string]bool)
		hasGemini  bool
		observedAt time.Time
		lastErr    error
	)
	for _, targetURL := range quotaReserveAntigravityURLs {
		body, cachedAt, errFetch := h.quotaReserveRequestWithMode(ctx, auth, http.MethodPost, targetURL, quotaReserveAntigravityHeaders, requestBody, background)
		if errFetch != nil {
			if errors.Is(errFetch, context.Canceled) {
				return nil, time.Time{}, errFetch
			}
			lastErr = errFetch
			continue
		}
		parsed, errParse := antigravityQuotaReserveBars(body)
		if errParse != nil {
			lastErr = errParse
			continue
		}
		if observedAt.IsZero() || (!cachedAt.IsZero() && cachedAt.Before(observedAt)) {
			observedAt = cachedAt
		}
		for _, bar := range parsed {
			if !seen[bar.ID] {
				seen[bar.ID] = true
				bars = append(bars, bar)
				hasGemini = hasGemini || strings.HasPrefix(bar.ID, "gemini-")
			}
		}
		if hasGemini {
			break
		}
	}
	if len(bars) == 0 {
		if lastErr == nil {
			lastErr = fmt.Errorf("Antigravity quota response had no buckets")
		}
		return nil, time.Time{}, lastErr
	}
	if observedAt.IsZero() {
		observedAt = time.Now().UTC()
	}
	return bars, observedAt, nil
}

func (h *Handler) antigravityPlanForAuth(ctx context.Context, auth *coreauth.Auth) string {
	return h.antigravityPlanForAuthWithMode(ctx, auth, false)
}

func (h *Handler) antigravityPlanForAuthWithMode(ctx context.Context, auth *coreauth.Auth, background bool) string {
	if auth == nil {
		return ""
	}
	for _, key := range []string{"paid_tier", "plan_type"} {
		if value := strings.TrimSpace(authAttribute(auth, key)); value != "" {
			return value
		}
		if value, ok := auth.Metadata[key].(string); ok && strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	body, _, err := h.quotaReserveRequestWithMode(
		ctx,
		auth,
		http.MethodPost,
		antigravityCodeAssistURL,
		quotaReserveAntigravityHeaders,
		`{"metadata":{"ideType":"ANTIGRAVITY"}}`,
		background,
	)
	if err != nil || !ojson.ValidBytes(body) {
		return ""
	}
	root := ojson.ParseBytes(body)
	for _, path := range []string{"paidTier.id", "paid_tier.id", "currentTier.id", "current_tier.id"} {
		if value := strings.TrimSpace(root.Get(path).String()); value != "" {
			return value
		}
	}
	return ""
}

func normalizeAntigravityPlanID(raw string) string {
	trimmed := strings.TrimSpace(raw)
	switch strings.ToLower(trimmed) {
	case "free-tier", "free":
		return "free"
	case "g1-pro-tier", "pro":
		return "pro"
	case "g1-ultra-lite-tier", "ultra-lite", "ultralite":
		return "ultra-lite"
	case "g1-ultra-tier", "ultra":
		return "ultra"
	default:
		return trimmed
	}
}

// antigravityQuotaReserveBars mirrors buildAntigravityQuotaGroups: one bar per bucket,
// keyed by its upstream bucketId (e.g. "gemini-5h", "3p-weekly").
func antigravityQuotaReserveBars(body []byte) ([]coreauth.QuotaReserveBar, error) {
	if !ojson.ValidBytes(body) {
		return nil, fmt.Errorf("decode Antigravity quota response: invalid JSON")
	}
	var bars []coreauth.QuotaReserveBar
	for _, group := range ojson.ParseBytes(body).Get("groups").Array() {
		for _, bucket := range group.Get("buckets").Array() {
			id := strings.TrimSpace(firstQuotaValue(bucket, "bucketId", "bucket_id").String())
			fraction, ok := parseNumericFraction(firstQuotaValue(bucket, "remainingFraction", "remaining_fraction"))
			if id == "" || !ok {
				continue
			}
			bars = append(bars, coreauth.QuotaReserveBar{
				ID:               id,
				RemainingPercent: clampRemaining(fraction * 100),
				ResetAt:          quotaResetTime(firstQuotaValue(bucket, "resetTime", "reset_time")),
			})
		}
	}
	return bars, nil
}
