package management

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/backend"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/model"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/store"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
)

type testQuotaHistoryService struct{}

func (testQuotaHistoryService) CredentialID(string, string, string) (*string, error) {
	value := "sanitized"
	return &value, nil
}
func (testQuotaHistoryService) RecordQuotaHistory(context.Context, []store.QuotaHistorySample) error {
	return nil
}
func (testQuotaHistoryService) QuotaHistory(context.Context, string, time.Time, time.Time) ([]store.QuotaHistorySample, error) {
	return nil, nil
}

func TestQuotaHistoryCollectorReusesCachedBaseUsage(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	proxy.setResponse(200, nil, `{"plan_type":"pro","rate_limit":{"secondary_window":{"used_percent":35,"limit_window_seconds":604800,"reset_after_seconds":3600}}}`)
	auth := h.authByIndex("credential-a-codex")
	quotaCall(t, h, proxy, "credential-a-codex", "GET", codexUsageQuotaURL, "same", "")
	samples, err := h.collectQuotaHistoryCredential(context.Background(), auth, "codex", testQuotaHistoryService{})
	if err != nil {
		t.Fatal(err)
	}
	if got := proxy.count.Load(); got != 1 {
		t.Fatalf("provider calls=%d, want one cached base request", got)
	}
	if len(samples) != 1 || samples[0].RemainingPercent != 65 || samples[0].PlanID != "pro" || samples[0].Source != "cpa_auto" {
		t.Fatalf("samples=%+v", samples)
	}
}

func TestQuotaHistoryCacheLeaderCancelsOnShutdown(t *testing.T) {
	cache := newAPICallQuotaCache(time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	done := make(chan quotaCallOutcome, 1)
	go func() {
		done <- cache.doBackground(ctx, quotaCacheKey{requestHash: "request", baseHash: "base"}, func(ctx context.Context) quotaCallOutcome { close(started); <-ctx.Done(); return quotaCallOutcome{} })
	}()
	<-started
	cancel()
	result := <-done
	if !result.callerCanceled {
		t.Fatal("canceled collector request was not marked canceled")
	}
	if len(cache.entries) != 0 {
		t.Fatal("canceled collector response was cached")
	}
}

func TestQuotaHistoryCollectorClaudeKeepsBothWeeklyWindows(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	proxy.setResponse(200, nil, `{"seven_day":{"utilization":20,"resets_at":"2030-01-02T00:00:00Z"},"iguana_necktie":{"utilization":70,"resets_at":"2030-01-03T00:00:00Z"}}`)
	auth := h.authByIndex("credential-a-claude")
	auth.Metadata["plan_type"] = "max"
	samples, err := h.collectQuotaHistoryCredential(context.Background(), auth, "claude", testQuotaHistoryService{})
	if err != nil || len(samples) != 2 || samples[0].WindowID != "seven-day" || samples[0].RemainingPercent != 80 || samples[1].WindowID != "seven-day-fable" || samples[1].RemainingPercent != 30 {
		t.Fatalf("samples=%+v err=%v", samples, err)
	}
	if proxy.count.Load() != 1 {
		t.Fatalf("provider calls=%d", proxy.count.Load())
	}
}

type quotaHistoryRetryService struct {
	cpauk.Service
	capabilities  cpauk.Capabilities
	writeFailures int
	recordCalls   int
	recorded      int
}

func (s *quotaHistoryRetryService) Capabilities() cpauk.Capabilities { return s.capabilities }

func (*quotaHistoryRetryService) CredentialID(string, string, string) (*string, error) {
	value := strings.Repeat("a", 64)
	return &value, nil
}

func (s *quotaHistoryRetryService) RecordQuotaHistory(_ context.Context, samples []store.QuotaHistorySample) error {
	s.recordCalls++
	if s.writeFailures > 0 {
		s.writeFailures--
		return errors.New("store unavailable")
	}
	s.recorded += len(samples)
	return nil
}

func (*quotaHistoryRetryService) QuotaHistory(context.Context, string, time.Time, time.Time) ([]store.QuotaHistorySample, error) {
	return nil, nil
}

type quotaHistoryFakeClock struct {
	now    time.Time
	waits  []time.Duration
	onWait func(context.Context, time.Duration) bool
}

func bindQuotaHistoryFakeClock(collector *quotaHistoryCollector, clock *quotaHistoryFakeClock, start time.Time) {
	clock.now = start
	collector.now = func() time.Time { return clock.now }
	collector.wait = func(ctx context.Context, delay time.Duration) bool {
		clock.waits = append(clock.waits, delay)
		clock.now = clock.now.Add(delay)
		if clock.onWait != nil {
			return clock.onWait(ctx, delay)
		}
		return ctx.Err() == nil
	}
}

func newQuotaHistoryCollectorTestHandler(t *testing.T, service *quotaHistoryRetryService, indexes ...string) *Handler {
	t.Helper()
	manager := coreauth.NewManager(nil, nil, nil)
	for _, index := range indexes {
		auth := &coreauth.Auth{ID: index, Index: index, Provider: "codex", Metadata: map[string]any{"access_token": "test-token"}}
		if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register %s: %v", index, errRegister)
		}
	}
	h := &Handler{
		cfg: &config.Config{
			Analytics:  config.AnalyticsConfig{Enabled: true},
			ClickHouse: config.ClickHouseConfig{DSN: "clickhouse://collector-test"},
		},
		authManager: manager,
		quotaCache:  newAPICallQuotaCache(time.Now),
	}
	h.SetAnalyticsService(service)
	return h
}

func quotaHistoryCollectorReady() cpauk.Capabilities {
	return cpauk.Capabilities{Supported: true, Enabled: true, Available: true, State: model.StateReady}
}

func quotaHistoryCollectorSamples(provider string) []backend.QuotaHistorySample {
	return []backend.QuotaHistorySample{{Provider: provider, CredentialID: strings.Repeat("a", 64), WindowID: "weekly", RemainingPercent: 50, Source: "cpa_auto"}}
}

func TestQuotaHistoryCollectorStartupReadinessRetriesEveryFifteenSeconds(t *testing.T) {
	service := &quotaHistoryRetryService{capabilities: cpauk.Capabilities{Supported: true, Enabled: true, Available: false, State: model.StateStarting}}
	h := newQuotaHistoryCollectorTestHandler(t, service)
	collector := newQuotaHistoryCollector(h)
	start := time.Date(2026, 12, 23, 11, 0, 0, 0, time.UTC)
	clock := &quotaHistoryFakeClock{}
	bindQuotaHistoryFakeClock(collector, clock, start)
	clock.onWait = func(context.Context, time.Duration) bool {
		if !clock.now.Before(start.Add(20 * time.Second)) {
			service.capabilities = quotaHistoryCollectorReady()
		}
		return true
	}

	got, ok := collector.waitForReady(context.Background())
	if !ok || got != service {
		t.Fatalf("waitForReady() = %T, %v", got, ok)
	}
	if !slices.Equal(clock.waits, []time.Duration{15 * time.Second, 15 * time.Second}) {
		t.Fatalf("readiness waits = %v", clock.waits)
	}
	if elapsed := clock.now.Sub(start); elapsed != 30*time.Second {
		t.Fatalf("ready after %v, want next 15s poll after 20s transition", elapsed)
	}
}

func TestQuotaHistoryCollectorMaintenanceReadinessRechecks(t *testing.T) {
	service := &quotaHistoryRetryService{capabilities: cpauk.Capabilities{Supported: true, Enabled: true, Available: false, State: model.StateReady}}
	h := newQuotaHistoryCollectorTestHandler(t, service)
	collector := newQuotaHistoryCollector(h)
	clock := &quotaHistoryFakeClock{}
	bindQuotaHistoryFakeClock(collector, clock, time.Date(2026, 12, 23, 11, 0, 0, 0, time.UTC))
	clock.onWait = func(context.Context, time.Duration) bool {
		service.capabilities.Available = true
		return true
	}

	if _, ok := collector.waitForReady(context.Background()); !ok {
		t.Fatal("maintenance readiness did not clear")
	}
	if len(clock.waits) != 1 || clock.waits[0] != quotaHistoryReadinessInterval {
		t.Fatalf("readiness waits = %v, want [%v]", clock.waits, quotaHistoryReadinessInterval)
	}
}

func TestQuotaHistoryCollectorPermanentDisableBacksOffHourly(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*Handler, *quotaHistoryRetryService)
	}{
		{name: "analytics disabled", configure: func(h *Handler, _ *quotaHistoryRetryService) { h.cfg.Analytics.Enabled = false }},
		{name: "missing clickhouse dsn", configure: func(h *Handler, _ *quotaHistoryRetryService) { h.cfg.ClickHouse.DSN = "" }},
		{name: "service disabled", configure: func(_ *Handler, service *quotaHistoryRetryService) {
			service.capabilities = cpauk.Capabilities{Supported: true, Enabled: false, State: model.StateDisabled}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			service := &quotaHistoryRetryService{capabilities: quotaHistoryCollectorReady()}
			h := newQuotaHistoryCollectorTestHandler(t, service)
			test.configure(h, service)
			collector := newQuotaHistoryCollector(h)
			clock := &quotaHistoryFakeClock{}
			bindQuotaHistoryFakeClock(collector, clock, time.Date(2026, 12, 23, 11, 0, 0, 0, time.UTC))
			clock.onWait = func(context.Context, time.Duration) bool { return false }

			if _, ok := collector.waitForReady(context.Background()); ok {
				t.Fatal("permanently disabled analytics unexpectedly became ready")
			}
			if len(clock.waits) != 1 || clock.waits[0] != quotaHistoryHourlyInterval {
				t.Fatalf("backoff waits = %v, want [%v]", clock.waits, quotaHistoryHourlyInterval)
			}
		})
	}
}

func TestQuotaHistoryCollectorStartupPassAndHourlyCadence(t *testing.T) {
	service := &quotaHistoryRetryService{capabilities: quotaHistoryCollectorReady()}
	h := newQuotaHistoryCollectorTestHandler(t, service, "credential-a")
	collector := newQuotaHistoryCollector(h)
	probeCalls := 0
	collector.probe = func(_ context.Context, _ *coreauth.Auth, provider string, _ quotaHistoryService) ([]backend.QuotaHistorySample, error) {
		probeCalls++
		return quotaHistoryCollectorSamples(provider), nil
	}
	clock := &quotaHistoryFakeClock{}
	bindQuotaHistoryFakeClock(collector, clock, time.Date(2026, 12, 23, 11, 4, 0, 0, time.UTC))
	clock.onWait = func(context.Context, time.Duration) bool { return false }

	collector.run(context.Background())
	if probeCalls != 1 || service.recorded != 1 {
		t.Fatalf("startup pass probes=%d recorded=%d, want 1/1", probeCalls, service.recorded)
	}
	if len(clock.waits) != 1 || clock.waits[0] != time.Hour {
		t.Fatalf("hourly wait = %v, want [1h]", clock.waits)
	}
}

func TestQuotaHistoryCollectorRetriesOnlyFailedCredentials(t *testing.T) {
	service := &quotaHistoryRetryService{capabilities: quotaHistoryCollectorReady()}
	h := newQuotaHistoryCollectorTestHandler(t, service, "credential-a", "credential-b")
	collector := newQuotaHistoryCollector(h)
	start := time.Date(2026, 12, 23, 11, 0, 0, 0, time.UTC)
	clock := &quotaHistoryFakeClock{}
	bindQuotaHistoryFakeClock(collector, clock, start)
	calls := map[string]int{}
	times := map[string][]time.Time{}
	collector.probe = func(_ context.Context, auth *coreauth.Auth, provider string, _ quotaHistoryService) ([]backend.QuotaHistorySample, error) {
		calls[auth.Index]++
		times[auth.Index] = append(times[auth.Index], clock.now)
		if auth.Index == "credential-b" && calls[auth.Index] < 3 {
			return nil, errors.New("upstream status 503")
		}
		return quotaHistoryCollectorSamples(provider), nil
	}

	collector.runCycle(context.Background(), service, start)
	if calls["credential-a"] != 1 || calls["credential-b"] != 3 {
		t.Fatalf("probe calls = %#v, want only failed credential retried", calls)
	}
	if len(times["credential-b"]) != 3 || !times["credential-b"][1].Equal(start.Add(2*time.Minute)) || !times["credential-b"][2].Equal(start.Add(5*time.Minute)) {
		t.Fatalf("failed credential retry times = %v, want +2m and +5m", times["credential-b"])
	}
}

func TestQuotaHistoryCollectorRetriesStoreWrites(t *testing.T) {
	service := &quotaHistoryRetryService{capabilities: quotaHistoryCollectorReady(), writeFailures: 2}
	h := newQuotaHistoryCollectorTestHandler(t, service, "credential-a")
	collector := newQuotaHistoryCollector(h)
	probeCalls := 0
	collector.probe = func(_ context.Context, _ *coreauth.Auth, provider string, _ quotaHistoryService) ([]backend.QuotaHistorySample, error) {
		probeCalls++
		return quotaHistoryCollectorSamples(provider), nil
	}
	clock := &quotaHistoryFakeClock{}
	bindQuotaHistoryFakeClock(collector, clock, time.Date(2026, 12, 23, 11, 0, 0, 0, time.UTC))

	collector.runCycle(context.Background(), service, clock.now)
	if probeCalls != 1 || service.recordCalls != 3 || service.recorded != 1 {
		t.Fatalf("probe=%d record calls=%d recorded=%d, want one probe and three writes", probeCalls, service.recordCalls, service.recorded)
	}
}

func TestQuotaHistoryCollectorDoesNotRetryPermanentFailures(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "401", err: errors.New("usage request returned status 401")},
		{name: "403", err: errors.New("usage request returned status 403")},
		{name: "unsupported", err: errQuotaHistoryUnsupportedProvider},
		{name: "429 defers to next hour", err: errors.New("usage request returned status 429")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			service := &quotaHistoryRetryService{capabilities: quotaHistoryCollectorReady()}
			h := newQuotaHistoryCollectorTestHandler(t, service, "credential-a")
			collector := newQuotaHistoryCollector(h)
			probeCalls := 0
			collector.probe = func(context.Context, *coreauth.Auth, string, quotaHistoryService) ([]backend.QuotaHistorySample, error) {
				probeCalls++
				return nil, test.err
			}
			clock := &quotaHistoryFakeClock{}
			bindQuotaHistoryFakeClock(collector, clock, time.Date(2026, 12, 23, 11, 0, 0, 0, time.UTC))

			collector.runCycle(context.Background(), service, clock.now)
			if probeCalls != 1 || len(clock.waits) != 0 {
				t.Fatalf("permanent failure probes=%d waits=%v, want one probe and no retries", probeCalls, clock.waits)
			}
		})
	}
}

func TestQuotaHistoryCollectorWarnsOncePerCredentialPerHour(t *testing.T) {
	logger := log.StandardLogger()
	previousHooks := logger.ReplaceHooks(make(log.LevelHooks))
	previousLevel := logger.GetLevel()
	previousOut := logger.Out
	hook := logtest.NewLocal(logger)
	logger.SetLevel(log.WarnLevel)
	t.Cleanup(func() {
		logger.ReplaceHooks(previousHooks)
		logger.SetLevel(previousLevel)
		logger.SetOutput(previousOut)
	})

	service := &quotaHistoryRetryService{capabilities: quotaHistoryCollectorReady()}
	h := newQuotaHistoryCollectorTestHandler(t, service, "credential-a")
	collector := newQuotaHistoryCollector(h)
	clock := &quotaHistoryFakeClock{}
	start := time.Date(2026, 12, 23, 11, 0, 0, 0, time.UTC)
	bindQuotaHistoryFakeClock(collector, clock, start)
	probeTimes := make([]time.Time, 0, 4)
	collector.probe = func(context.Context, *coreauth.Auth, string, quotaHistoryService) ([]backend.QuotaHistorySample, error) {
		probeTimes = append(probeTimes, clock.now)
		return nil, errors.New("upstream status 503")
	}

	collector.runCycle(context.Background(), service, start)
	if len(probeTimes) != 4 || !probeTimes[0].Equal(start) || !probeTimes[1].Equal(start.Add(2*time.Minute)) || !probeTimes[2].Equal(start.Add(5*time.Minute)) || !probeTimes[3].Equal(start.Add(12*time.Minute)) {
		t.Fatalf("probe times = %v, want initial,+2m,+5m,+12m", probeTimes)
	}
	collector.runCycle(context.Background(), service, start)
	warnings := 0
	for _, entry := range hook.AllEntries() {
		if entry.Level == log.WarnLevel && entry.Message == quotaHistoryWarningLogMessage {
			warnings++
			if entry.Data["provider"] != "codex" || entry.Data["reason"] != quotaHistoryProbeReason {
				t.Fatalf("warning fields = %#v", entry.Data)
			}
		}
	}
	if warnings != 1 {
		t.Fatalf("warnings = %d, want one per credential per hour", warnings)
	}
	collector.runCycle(context.Background(), service, start.Add(time.Hour))
	warnings = 0
	for _, entry := range hook.AllEntries() {
		if entry.Level == log.WarnLevel && entry.Message == quotaHistoryWarningLogMessage {
			warnings++
		}
	}
	if warnings != 2 {
		t.Fatalf("warnings after next hour = %d, want one per hour", warnings)
	}
}

func TestQuotaHistoryCollectorStopsSpacingOnCancel(t *testing.T) {
	service := &quotaHistoryRetryService{capabilities: quotaHistoryCollectorReady()}
	h := newQuotaHistoryCollectorTestHandler(t, service, "credential-a", "credential-b")
	collector := newQuotaHistoryCollector(h)
	ctx, cancel := context.WithCancel(context.Background())
	probeCalls := 0
	collector.probe = func(context.Context, *coreauth.Auth, string, quotaHistoryService) ([]backend.QuotaHistorySample, error) {
		probeCalls++
		return quotaHistoryCollectorSamples("codex"), nil
	}
	collector.wait = func(ctx context.Context, _ time.Duration) bool {
		cancel()
		return ctx.Err() == nil
	}

	collector.runCycle(ctx, service, time.Now())
	if probeCalls != 1 {
		t.Fatalf("probes after cancellation = %d, want 1", probeCalls)
	}
}

// Run with -race: a config reload may replace the config while the collector reads it.
func TestQuotaHistoryCollectorReadsConfigDuringReload(t *testing.T) {
	h := NewHandlerWithoutConfigFilePath(&config.Config{}, nil)
	collector := &quotaHistoryCollector{handler: h}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 100 {
			h.SetConfig(&config.Config{})
		}
	}()
	for range 100 {
		collector.configPermanentlyDisabled()
	}
	<-done
}

func TestQuotaHistoryCollectorAntigravitySamplesWeeklyAndPlan(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "host1"):
			_, _ = w.Write([]byte(`{"groups":[{"groupId":"3p","buckets":[{"bucketId":"3p-weekly","remainingFraction":0.25,"resetTime":"2030-01-05T00:00:00Z"}]}]}`))
		case strings.Contains(r.URL.Path, "host2"):
			_, _ = w.Write([]byte(`{"groups":[{"groupId":"gemini","buckets":[{"bucketId":"gemini-5h","remainingFraction":0.5,"resetTime":"2030-01-02T05:00:00Z"},{"bucketId":"gemini-weekly","remainingFraction":0.82,"resetTime":"2030-01-08T00:00:00Z"}]}]}`))
		case strings.Contains(r.URL.Path, "loadCodeAssist"):
			_, _ = w.Write([]byte(`{"paidTier":{"id":"g1-ultra-lite-tier","name":"Google AI Ultra Lite"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	origQuotaURLs := quotaReserveAntigravityURLs
	origCodeAssistURL := antigravityCodeAssistURL
	quotaReserveAntigravityURLs = []string{
		server.URL + "/host1/v1internal:retrieveUserQuotaSummary",
		server.URL + "/host2/v1internal:retrieveUserQuotaSummary",
	}
	antigravityCodeAssistURL = server.URL + "/v1internal:loadCodeAssist"
	t.Cleanup(func() {
		quotaReserveAntigravityURLs = origQuotaURLs
		antigravityCodeAssistURL = origCodeAssistURL
	})

	auth := &coreauth.Auth{
		ID:       "antigravity-history-1",
		Index:    "credential-a-antigravity",
		Provider: "antigravity",
		Metadata: map[string]any{
			"access_token": "test-token",
			"project_id":   "proj-history",
			"expired":      time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
		},
	}
	manager := coreauth.NewManager(nil, nil, nil)
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatal(err)
	}
	h := NewHandler(nil, "", manager)
	collector := newQuotaHistoryCollector(h)
	targets := collector.targets()
	if len(targets) != 1 || targets[0].provider != "antigravity" {
		t.Fatalf("targets = %+v, want antigravity target", targets)
	}

	samples, err := h.collectQuotaHistoryCredential(context.Background(), auth, "antigravity", testQuotaHistoryService{})
	if err != nil {
		t.Fatalf("collectQuotaHistoryCredential: %v", err)
	}
	if len(samples) != 1 {
		t.Fatalf("samples = %+v, want 1", samples)
	}
	got := samples[0]
	if got.Provider != "antigravity" || got.WindowID != "gemini-weekly" || got.RemainingPercent != 82 || got.PlanID != "ultra-lite" || got.Source != "cpa_auto" {
		t.Fatalf("sample = %+v", got)
	}
	if got.PeriodHours == nil || *got.PeriodHours != 168 {
		t.Fatalf("period_hours = %v, want 168", got.PeriodHours)
	}
	if got.ResetAt == nil || got.ResetAt.Format(time.RFC3339) != "2030-01-08T00:00:00Z" {
		t.Fatalf("reset_at = %v, want 2030-01-08T00:00:00Z", got.ResetAt)
	}
	if calls.Load() != 3 {
		t.Fatalf("upstream calls = %d, want 3 (2 quota hosts + 1 loadCodeAssist)", calls.Load())
	}

	// Second call reuses the shared quota cache without hitting upstream again.
	samples2, err := h.collectQuotaHistoryCredential(context.Background(), auth, "antigravity", testQuotaHistoryService{})
	if err != nil || len(samples2) != 1 || samples2[0].RemainingPercent != 82 {
		t.Fatalf("cached second call = %+v, err=%v", samples2, err)
	}
	if calls.Load() != 3 {
		t.Fatalf("cached call hit upstream: calls = %d, want 3", calls.Load())
	}
}
