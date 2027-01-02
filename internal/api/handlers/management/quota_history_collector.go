package management

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/backend"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/model"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

const (
	quotaHistoryHourlyInterval    = time.Hour
	quotaHistoryReadinessInterval = 15 * time.Second
	quotaHistoryProbeSpacing      = time.Second
	quotaHistoryPassTimeLayout    = "2006-01-02T15"
	quotaHistoryWarningLogMessage = "quota history sampling failed for the hour"
	quotaHistoryUnsupportedReason = "unsupported provider"
	quotaHistoryProbeReason       = "probe failed after retries"
	quotaHistoryProbeAuthReason   = "probe unauthorized"
	quotaHistoryProbeLimitReason  = "probe rate limited"
	quotaHistoryStoreWriteReason  = "store write failed after retries"
)

var (
	errQuotaHistoryUnsupportedProvider = errors.New("unsupported quota provider")
	quotaHistoryRetryOffsets           = []time.Duration{2 * time.Minute, 5 * time.Minute, 12 * time.Minute}
)

type quotaHistoryTarget struct {
	auth     *coreauth.Auth
	provider string
}

type quotaHistoryFailure struct {
	target      quotaHistoryTarget
	samples     []backend.QuotaHistorySample
	err         error
	kind        string
	permanent   bool
	stopRetries bool
}

type quotaHistoryCollector struct {
	handler  *Handler
	now      func() time.Time
	wait     func(context.Context, time.Duration) bool
	probe    func(context.Context, *coreauth.Auth, string, quotaHistoryService) ([]backend.QuotaHistorySample, error)
	warnings map[string]struct{}
	warnHour string
}

// RunQuotaHistoryCollector samples supported credentials hourly, spacing upstream reads.
// Analytics readiness gates the startup pass so restarts cannot skip coverage.
// Cancellation interrupts readiness waits, spacing waits, retry waits, and any
// in-flight request.
func (h *Handler) RunQuotaHistoryCollector(ctx context.Context) {
	if h == nil || h.authManager == nil {
		return
	}
	newQuotaHistoryCollector(h).run(ctx)
}

func newQuotaHistoryCollector(h *Handler) *quotaHistoryCollector {
	return &quotaHistoryCollector{
		handler:  h,
		now:      time.Now,
		wait:     waitQuotaHistory,
		probe:    h.collectQuotaHistoryCredential,
		warnings: make(map[string]struct{}),
	}
}

func waitQuotaHistory(ctx context.Context, delay time.Duration) bool {
	if ctx == nil {
		ctx = context.Background()
	}
	if delay <= 0 {
		select {
		case <-ctx.Done():
			return false
		default:
			return true
		}
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (c *quotaHistoryCollector) run(ctx context.Context) {
	for {
		service, ok := c.waitForReady(ctx)
		if !ok {
			return
		}
		start := c.now()
		c.runCycle(ctx, service, start)
		if ctx.Err() != nil {
			return
		}
		next := start.Add(quotaHistoryHourlyInterval)
		delay := next.Sub(c.now())
		if delay < 0 {
			delay = 0
		}
		if !c.wait(ctx, delay) {
			return
		}
	}
}

func (c *quotaHistoryCollector) waitForReady(ctx context.Context) (quotaHistoryService, bool) {
	for {
		service, delay, ready := c.readiness()
		if ready {
			return service, true
		}
		if !c.wait(ctx, delay) {
			return nil, false
		}
	}
}

func (c *quotaHistoryCollector) readiness() (quotaHistoryService, time.Duration, bool) {
	if c == nil || c.handler == nil {
		return nil, quotaHistoryReadinessInterval, false
	}
	if c.configPermanentlyDisabled() {
		return nil, quotaHistoryHourlyInterval, false
	}
	analytics := c.handler.analyticsService()
	if analytics == nil {
		return nil, quotaHistoryReadinessInterval, false
	}
	capabilities := analytics.Capabilities()
	if !capabilities.Enabled || capabilities.State == model.StateDisabled {
		return nil, quotaHistoryHourlyInterval, false
	}
	if !capabilities.Available {
		return nil, quotaHistoryReadinessInterval, false
	}
	service, err := c.handler.quotaHistoryService()
	if err != nil {
		if errors.Is(err, cpauk.ErrDisabled) {
			return nil, quotaHistoryHourlyInterval, false
		}
		return nil, quotaHistoryReadinessInterval, false
	}
	return service, 0, true
}

func (c *quotaHistoryCollector) configPermanentlyDisabled() bool {
	if c == nil || c.handler == nil {
		return false
	}
	c.handler.mu.Lock()
	defer c.handler.mu.Unlock()
	cfg := c.handler.cfg
	return cfg != nil && (!cfg.Analytics.Enabled || strings.TrimSpace(cfg.ClickHouse.DSN) == "")
}

func (c *quotaHistoryCollector) runCycle(ctx context.Context, service quotaHistoryService, start time.Time) {
	targets := c.targets()
	if len(targets) == 0 {
		return
	}
	failures := c.probeTargets(ctx, service, targets)
	for _, offset := range quotaHistoryRetryOffsets {
		if ctx.Err() != nil || !hasRetryableQuotaHistoryFailure(failures) {
			break
		}
		if !c.waitUntil(ctx, start.Add(offset)) {
			return
		}
		failures = c.retryFailures(ctx, service, failures)
	}
	if ctx.Err() != nil {
		return
	}
	c.warnFailures(start, failures)
}

func (c *quotaHistoryCollector) targets() []quotaHistoryTarget {
	if c == nil || c.handler == nil || c.handler.authManager == nil {
		return nil
	}
	auths := c.handler.authManager.List()
	targets := make([]quotaHistoryTarget, 0, len(auths))
	for _, auth := range auths {
		if auth == nil || auth.Disabled || auth.Status == coreauth.StatusDisabled {
			continue
		}
		provider := coreauth.QuotaRecoveryProviderForAuth(auth)
		if provider == "" {
			continue
		}
		auth.EnsureIndex()
		targets = append(targets, quotaHistoryTarget{auth: auth, provider: provider})
	}
	return targets
}

func (c *quotaHistoryCollector) probeTargets(ctx context.Context, service quotaHistoryService, targets []quotaHistoryTarget) []*quotaHistoryFailure {
	failures := make([]*quotaHistoryFailure, 0)
	for index, target := range targets {
		if ctx.Err() != nil {
			return nil
		}
		if index > 0 && !c.wait(ctx, quotaHistoryProbeSpacing) {
			return nil
		}
		if failure := c.probeTarget(ctx, service, target); failure != nil {
			failures = append(failures, failure)
		}
	}
	return failures
}

func (c *quotaHistoryCollector) probeTarget(ctx context.Context, service quotaHistoryService, target quotaHistoryTarget) *quotaHistoryFailure {
	samples, errProbe := c.probe(ctx, target.auth, target.provider, service)
	if errProbe != nil {
		failure := &quotaHistoryFailure{target: target, err: errProbe, kind: "probe"}
		setQuotaHistoryFailurePolicy(failure)
		return failure
	}
	if len(samples) == 0 {
		return nil
	}
	if errWrite := service.RecordQuotaHistory(ctx, samples); errWrite != nil {
		return &quotaHistoryFailure{target: target, samples: samples, err: errWrite, kind: "write"}
	}
	return nil
}

func (c *quotaHistoryCollector) retryFailures(ctx context.Context, service quotaHistoryService, failures []*quotaHistoryFailure) []*quotaHistoryFailure {
	retained := make([]*quotaHistoryFailure, 0, len(failures))
	for index, failure := range failures {
		if ctx.Err() != nil {
			return nil
		}
		if index > 0 && !c.wait(ctx, quotaHistoryProbeSpacing) {
			return nil
		}
		if failure == nil || failure.permanent || failure.stopRetries {
			retained = append(retained, failure)
			continue
		}
		if failure.kind == "write" {
			if errWrite := service.RecordQuotaHistory(ctx, failure.samples); errWrite == nil {
				continue
			} else {
				failure.err = errWrite
				retained = append(retained, failure)
				continue
			}
		}
		samples, errProbe := c.probe(ctx, failure.target.auth, failure.target.provider, service)
		if errProbe != nil {
			failure.err = errProbe
			failure.kind = "probe"
			setQuotaHistoryFailurePolicy(failure)
			retained = append(retained, failure)
			continue
		}
		if len(samples) == 0 {
			continue
		}
		if errWrite := service.RecordQuotaHistory(ctx, samples); errWrite != nil {
			failure.samples = samples
			failure.err = errWrite
			failure.kind = "write"
			retained = append(retained, failure)
		}
	}
	return retained
}

func (c *quotaHistoryCollector) waitUntil(ctx context.Context, at time.Time) bool {
	delay := at.Sub(c.now())
	if delay <= 0 {
		return ctx.Err() == nil
	}
	return c.wait(ctx, delay)
}

func hasRetryableQuotaHistoryFailure(failures []*quotaHistoryFailure) bool {
	for _, failure := range failures {
		if failure != nil && !failure.permanent && !failure.stopRetries {
			return true
		}
	}
	return false
}

func setQuotaHistoryFailurePolicy(failure *quotaHistoryFailure) {
	if failure == nil || failure.err == nil {
		return
	}
	message := strings.ToLower(failure.err.Error())
	failure.permanent = errors.Is(failure.err, errQuotaHistoryUnsupportedProvider) ||
		strings.Contains(message, "status 401") || strings.Contains(message, "status 403")
	// The existing probe API does not expose Retry-After. A 429 is therefore
	// conservatively deferred to the next hourly cycle instead of retrying
	// inside a known rate-limit window.
	failure.stopRetries = strings.Contains(message, "status 429")
}

func (c *quotaHistoryCollector) warnFailures(start time.Time, failures []*quotaHistoryFailure) {
	if c == nil || len(failures) == 0 {
		return
	}
	if c.warnings == nil {
		c.warnings = make(map[string]struct{})
	}
	hour := start.UTC().Format(quotaHistoryPassTimeLayout)
	if c.warnHour != hour {
		clear(c.warnings)
		c.warnHour = hour
	}
	for _, failure := range failures {
		if failure == nil {
			continue
		}
		authIndex := failure.target.auth.Index
		warningKey := authIndex + "\x00" + hour
		if _, warned := c.warnings[warningKey]; warned {
			continue
		}
		c.warnings[warningKey] = struct{}{}
		log.WithFields(log.Fields{
			"provider":   failure.target.provider,
			"auth_index": authIndex,
			"reason":     quotaHistoryFailureReason(failure),
		}).Warn(quotaHistoryWarningLogMessage)
	}
}

func quotaHistoryFailureReason(failure *quotaHistoryFailure) string {
	if failure == nil {
		return quotaHistoryProbeReason
	}
	switch failure.kind {
	case "write":
		return quotaHistoryStoreWriteReason
	}
	if failure.err == nil {
		return quotaHistoryProbeReason
	}
	if errors.Is(failure.err, errQuotaHistoryUnsupportedProvider) {
		return quotaHistoryUnsupportedReason
	}
	message := strings.ToLower(failure.err.Error())
	switch {
	case strings.Contains(message, "status 401"), strings.Contains(message, "status 403"):
		return quotaHistoryProbeAuthReason
	case strings.Contains(message, "status 429"):
		return quotaHistoryProbeLimitReason
	default:
		return quotaHistoryProbeReason
	}
}

func (h *Handler) collectQuotaHistoryCredential(ctx context.Context, auth *coreauth.Auth, provider string, service quotaHistoryService) ([]backend.QuotaHistorySample, error) {
	auth.EnsureIndex()
	id, err := service.CredentialID(provider, auth.Index, auth.ID)
	if err != nil || id == nil {
		return nil, err
	}
	plan := strings.TrimSpace(authAttribute(auth, "plan_type"))
	if plan == "" {
		plan, _ = auth.Metadata["plan_type"].(string)
	}
	var samples []backend.QuotaHistorySample
	appendWindow := func(window string, remaining float64, reset *time.Time, hours, capacity *float64) {
		if math.IsNaN(remaining) || math.IsInf(remaining, 0) || remaining < 0 || remaining > 100 {
			return
		}
		if plan != "" && !quotaHistoryIdentifier.MatchString(plan) {
			plan = ""
		}
		samples = append(samples, backend.QuotaHistorySample{Provider: provider, CredentialID: *id, WindowID: window, RemainingPercent: remaining, ResetAt: reset, PeriodHours: hours, Capacity: capacity, PlanID: plan, Source: "cpa_auto"})
	}
	if provider == "antigravity" {
		bars, _, errProbe := h.antigravityQuotaReserveProbeWithMode(ctx, auth, true)
		if errProbe != nil {
			return nil, errProbe
		}
		if resolved := normalizeAntigravityPlanID(h.antigravityPlanForAuthWithMode(ctx, auth, true)); resolved != "" {
			plan = resolved
		} else {
			plan = normalizeAntigravityPlanID(plan)
		}
		if bar, ok := selectAntigravityQuotaHistoryBar(bars); ok {
			var reset *time.Time
			if !bar.ResetAt.IsZero() {
				value := bar.ResetAt.UTC()
				reset = &value
			}
			var period *float64
			if strings.Contains(strings.ToLower(bar.ID), "weekly") {
				hours := 168.0
				period = &hours
			}
			appendWindow(bar.ID, bar.RemainingPercent, reset, period, nil)
		}
		return samples, nil
	}
	var endpoint, name string
	switch provider {
	case "claude":
		endpoint, name = claudeUsageQuotaURL, "Claude"
	case "codex":
		endpoint, name = codexUsageQuotaURL, "Codex"
	case "opencode-go":
		endpoint, name = opencodeGoUsageQuotaURL, "OpenCode Go"
	case "zai":
		endpoint, name = zaiUsageQuotaURL, "Z.ai"
	case "kiro":
		endpoint, name = kiroUsageLimitsURL(auth), "Kiro"
	case "opendesign":
		endpoint, name = opendesignQuotaURL(auth), "OpenDesign"
	default:
		return nil, errQuotaHistoryUnsupportedProvider
	}
	_, err = runUsageProbeWindowsWithMode(ctx, h, auth, name, endpoint, func(body []byte) ([]model.ProviderQuotaWindow, error) {
		root := ojson.ParseBytes(body)
		if !ojson.ValidBytes(body) {
			return nil, fmt.Errorf("invalid quota response")
		}
		switch provider {
		case "claude":
			period := 168.0
			add := func(id string, row ojson.Result) {
				used := firstQuotaField(row, "utilization", "percent")
				if !used.Exists() {
					return
				}
				var reset *time.Time
				if parsed, e := time.Parse(time.RFC3339, row.Get("resets_at").String()); e == nil {
					value := parsed.UTC()
					reset = &value
				}
				appendWindow(id, 100-used.Float(), reset, &period, nil)
			}
			add("seven-day", root.Get("seven_day"))
			hasScoped := false
			for _, row := range root.Get("limits").Array() {
				if row.Get("kind").String() == "weekly_scoped" && strings.EqualFold(row.Get("scope.model.display_name").String(), "fable") {
					add("seven-day-fable", row)
					hasScoped = true
					break
				}
			}
			if !hasScoped {
				add("seven-day-fable", root.Get("iguana_necktie"))
			}
		case "codex":
			if raw := firstQuotaField(root, "plan_type", "planType").String(); raw != "" {
				plan = raw
			}
			rate := firstQuotaField(root, "rate_limit", "rateLimit")
			var best ojson.Result
			var bestSeconds float64
			for _, key := range []string{"primary_window", "secondary_window", "primaryWindow", "secondaryWindow"} {
				row := rate.Get(key)
				if !row.Exists() {
					continue
				}
				secs := firstQuotaField(row, "limit_window_seconds", "limitWindowSeconds").Float()
				if !best.Exists() || secs > bestSeconds {
					best = row
					bestSeconds = secs
				}
			}
			used := firstQuotaField(best, "used_percent", "usedPercent")
			if used.Exists() {
				var reset *time.Time
				seconds := firstQuotaField(best, "reset_at", "resetAt").Int()
				if seconds == 0 {
					after := firstQuotaField(best, "reset_after_seconds", "resetAfterSeconds").Int()
					if after > 0 {
						seconds = time.Now().Unix() + after
					}
				}
				if seconds > 0 {
					value := time.Unix(seconds, 0).UTC()
					reset = &value
				}
				hours := bestSeconds / 3600
				windowID := "weekly"
				if hours >= 28*24 {
					windowID = "monthly"
				} else if hours <= 24 {
					windowID = "daily"
				}
				appendWindow(windowID, 100-used.Float(), reset, &hours, nil)
			}
		case "kiro":
			subscription := firstQuotaField(root, "subscriptionInfo", "SubscriptionInfo")
			plan = firstQuotaField(subscription, "type", "subscriptionType", "subscription_type").String()
			for index, row := range firstQuotaField(root, "usageBreakdownList", "UsageBreakdownList").Array() {
				resource := firstQuotaField(row, "resourceType", "displayName").String()
				if resource == "" {
					resource = "AGENTIC_REQUEST"
				}
				add := func(kind string, value ojson.Result) {
					usage := firstQuotaField(value, "currentUsageWithPrecision", "currentUsage", "used")
					limit := firstQuotaField(value, "usageLimitWithPrecision", "usageLimit", "limit")
					if !limit.Exists() || limit.Float() <= 0 {
						return
					}
					cap := limit.Float()
					remaining := math.Max(0, math.Min(100, (cap-usage.Float())/cap*100))
					var reset *time.Time
					seconds := firstQuotaField(value, "nextDateReset", "nextDateResetUnix").Float()
					if seconds > 0 {
						if seconds > 1e11 {
							seconds /= 1000
						}
						parsed := time.Unix(0, int64(seconds*float64(time.Second))).UTC()
						reset = &parsed
					}
					appendWindow(fmt.Sprintf("kiro-%s-%s-%d", kind, strings.ToLower(resource), index), remaining, reset, nil, &cap)
				}
				add("included", row)
				trial := firstQuotaField(row, "freeTrialInfo", "FreeTrialInfo")
				if trial.Exists() {
					add("trial", trial)
				}
			}
		case "opendesign":
			windows, parseErr := opendesignQuotaBarsToWindows(body)
			if parseErr != nil {
				return nil, parseErr
			}
			for _, window := range windows {
				if window.Percent == nil {
					continue
				}
				appendWindow(window.Label, 100-*window.Percent, window.ResetsAt, nil, nil)
			}
		default:
			if provider == "zai" {
				plan = root.Get("data.level").String()
			}
			var windows []model.ProviderQuotaWindow
			var parseErr error
			switch provider {
			case "opencode-go":
				windows, parseErr = parseOpenCodeGoQuota(body)
			case "zai":
				windows, parseErr = parseZaiQuota(body, time.Now().UTC())
			}
			if parseErr != nil {
				return nil, parseErr
			}
			for _, window := range windows {
				if window.Percent == nil {
					continue
				}
				var capacity *float64
				if provider == "kiro" && window.Limit != nil {
					v := float64(*window.Limit)
					capacity = &v
				}
				var period *float64
				if window.Label == "weekly" {
					hours := 168.0
					period = &hours
				}
				appendWindow(window.Label, 100-*window.Percent, window.ResetsAt, period, capacity)
			}
		}
		return nil, nil
	}, true)
	return samples, err
}

func selectAntigravityQuotaHistoryBar(bars []coreauth.QuotaReserveBar) (coreauth.QuotaReserveBar, bool) {
	if len(bars) == 0 {
		return coreauth.QuotaReserveBar{}, false
	}
	matchers := []func(string) bool{
		func(id string) bool { return id == "gemini-weekly" },
		func(id string) bool { return strings.HasPrefix(id, "gemini-") && strings.Contains(id, "weekly") },
		func(id string) bool {
			return id == "weekly" || strings.HasSuffix(id, "-weekly") || strings.Contains(id, "weekly")
		},
		func(id string) bool { return strings.Contains(id, "monthly") },
		func(id string) bool { return strings.Contains(id, "daily") },
	}
	for _, match := range matchers {
		for _, bar := range bars {
			if match(strings.ToLower(strings.TrimSpace(bar.ID))) {
				return bar, true
			}
		}
	}
	return bars[0], true
}
