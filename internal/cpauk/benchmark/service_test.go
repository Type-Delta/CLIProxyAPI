package benchmark

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

type fakeClock struct{ now time.Time }

func (c *fakeClock) advance(d time.Duration) { c.now = c.now.Add(d) }

func testSettings() Settings {
	settings := defaultSettings()
	settings.TaskCount, settings.Repeats, settings.Concurrency = 2, 1, 2
	settings.Models = []ModelEntry{
		{Model: "gpt-6.2-sol", Providers: []string{"codex"}, Efforts: []string{"high"}, Scheduled: true},
		{Model: "claude-opus-5-6", Efforts: []string{"high"}},
	}
	return settings
}

func newTestService(t *testing.T, usage UsageReader) (*Service, *fakeClock, string) {
	t.Helper()
	clock := &fakeClock{now: time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)}
	path := filepath.Join(t.TempDir(), "analytics", "benchmarks.json")
	service, err := New(Options{Path: path, Usage: usage, Now: func() time.Time { return clock.now }})
	if err != nil {
		t.Fatal(err)
	}
	if err = service.UpdateSettings(testSettings()); err != nil {
		t.Fatal(err)
	}
	return service, clock, path
}

func poll(t *testing.T, service *Service, setID string, running []string, slots int) PollResponse {
	t.Helper()
	response, err := service.Poll(context.Background(), PollRequest{Host: "box", Version: "1", SuiteRevision: "rev", Cases: []string{"a", "b", "c"},
		SetID: setID, Running: running, FreeSlots: slots})
	if err != nil {
		t.Fatal(err)
	}
	return response
}

func leases(response PollResponse) []string {
	result := []string{}
	for _, assignment := range response.Assignments {
		result = append(result, assignment.Lease)
	}
	return result
}

func TestCaseTitlesSurviveRestart(t *testing.T) {
	service, _, path := newTestService(t, goodUsage)
	if _, err := service.Poll(context.Background(), PollRequest{Host: "box", SuiteRevision: "rev", Cases: []string{"a", "b"},
		CaseTitles: map[string]string{"a": " Fix the parser ", "b": " ", "unknown": "ignored"}}); err != nil {
		t.Fatal(err)
	}
	reloaded, err := New(Options{Path: path, Usage: goodUsage})
	if err != nil {
		t.Fatal(err)
	}
	if titles := reloaded.Results().CaseTitles; len(titles) != 1 || titles["a"] != "Fix the parser" {
		t.Fatalf("titles = %v", titles)
	}
}

func goodUsage(context.Context, string, time.Time, time.Time) (Usage, error) {
	cost := int64(500_000_000)
	return Usage{Requests: 3, TotalTokens: 100, CostNanoUSD: &cost}, nil
}

func TestSetRunsTargetsInOrderAndRotatesKey(t *testing.T) {
	service, clock, path := newTestService(t, goodUsage)
	poll(t, service, "", nil, 0)
	if err := service.Start(nil); err != nil {
		t.Fatal(err)
	}
	first := poll(t, service, "", nil, 5)
	if len(first.Assignments) != 2 || first.Key == "" || !service.KeyValid(first.Key) {
		t.Fatalf("first poll = %+v", first)
	}
	if service.Policy().Allows("claude", "x") || !service.Policy().Allows("codex", "x") {
		t.Fatal("the running target's provider must limit credentials")
	}
	// A restart keeps the key working because only its hash is stored.
	restarted, err := New(Options{Path: path, Now: service.options.Now})
	if err != nil || !restarted.KeyValid(first.Key) {
		t.Fatalf("key lost on restart: %v", err)
	}
	if err = service.Report(Report{Lease: first.Assignments[0].Lease, Outcome: OutcomePass, SessionID: "codex:1"}); err != nil {
		t.Fatal(err)
	}
	again := poll(t, service, first.SetID, leases(first)[1:], 5)
	if len(again.Assignments) != 0 || again.Key != "" {
		t.Fatalf("second target started before the first finished: %+v", again)
	}
	_ = service.Report(Report{Lease: first.Assignments[1].Lease, Outcome: OutcomeFail, SessionID: "codex:2"})
	second := poll(t, service, first.SetID, nil, 5)
	if len(second.Assignments) != 2 || second.Assignments[0].Harness != HarnessClaude || second.Key != "" {
		t.Fatalf("second target = %+v", second)
	}
	for _, lease := range leases(second) {
		_ = service.Report(Report{Lease: lease, Outcome: OutcomePass, SessionID: "claude:x"})
	}
	clock.advance(settleDelay)
	service.settle(context.Background())
	service.advance()
	if service.KeyValid(first.Key) {
		t.Fatal("the key must stop working when the set ends")
	}
	results := service.Results()
	sol := results.Sets[0].Targets[0]
	if results.Sets[0].State != SetCompleted || sol.Passed != 1 || sol.Graded != 2 || sol.TotalCostUSD != 1 {
		t.Fatalf("results = %+v", results.Sets[0])
	}
	if err = service.Start(nil); err != nil {
		t.Fatal(err)
	}
	if next := poll(t, service, first.SetID, nil, 1); next.Key == "" || next.Key == first.Key {
		t.Fatal("each set needs a new key value")
	}
}

func TestProviderFailuresAreRetriedAndNeverScored(t *testing.T) {
	cost := int64(1_000_000_000)
	service, clock, _ := newTestService(t, func(context.Context, string, time.Time, time.Time) (Usage, error) {
		return Usage{Requests: 2, CostNanoUSD: &cost, LastRequestFailed: true}, nil
	})
	poll(t, service, "", nil, 0)
	if err := service.Start([]string{"codex/gpt-6.2-sol@high"}); err != nil {
		t.Fatal(err)
	}
	for range maxTries {
		response := poll(t, service, "", nil, 2)
		if len(response.Assignments) != 2 {
			t.Fatalf("assignments = %d", len(response.Assignments))
		}
		for _, lease := range leases(response) {
			_ = service.Report(Report{Lease: lease, Outcome: OutcomeFail, SessionID: "codex:1"})
		}
		clock.advance(settleDelay)
		service.settle(context.Background())
	}
	service.advance()
	target := service.Results().Sets[0].Targets[0]
	if target.Graded != 0 || target.Invalid != 2 || target.InvalidReasons[ReasonProviderError] != 2 || target.TotalCostUSD != 6 {
		t.Fatalf("target = %+v", target)
	}
	logs := service.Logs(LogQuery{Page: 1, PageSize: 4})
	if logs.Total != 6 || len(logs.Entries) != 4 || logs.Totals.CostUSD != 6 || logs.Entries[0].Try != 3 || logs.Entries[0].Retried {
		t.Fatalf("logs = %+v", logs)
	}
	if retried := service.Logs(LogQuery{Result: "retried", Page: 1, PageSize: 50}); retried.Total != 4 || retried.Entries[3].Try != 1 {
		t.Fatalf("retried = %+v", retried)
	}
}

func TestLostAndStaleLeases(t *testing.T) {
	service, _, _ := newTestService(t, goodUsage)
	poll(t, service, "", nil, 0)
	if err := service.Start(nil); err != nil {
		t.Fatal(err)
	}
	first := poll(t, service, "", nil, 1)
	// The runner restarted: it no longer knows the lease or the key.
	second := poll(t, service, "", nil, 1)
	if len(second.Assignments) != 1 || second.Assignments[0].Lease == first.Assignments[0].Lease || second.Key == "" {
		t.Fatalf("second = %+v", second)
	}
	if service.KeyValid(first.Key) {
		t.Fatal("the replaced key must stop working")
	}
	if err := service.Report(Report{Lease: first.Assignments[0].Lease, Outcome: OutcomePass}); err != nil {
		t.Fatal(err)
	}
	if service.Status().Active.Done != 0 || service.doc.Sets[0].Attempts[0].State != AttemptRunning {
		t.Fatal("a stale report must be ignored")
	}
	if err := service.Cancel("another"); !errors.Is(err, ErrConflict) {
		t.Fatalf("cancelling another set = %v", err)
	}
	if err := service.Cancel(""); err != nil {
		t.Fatal(err)
	}
	if stopped := poll(t, service, "", leases(second), 1); len(stopped.Cancel) != 1 || len(stopped.Assignments) != 0 {
		t.Fatalf("stopped = %+v", stopped)
	}
}

func TestPauseFinishesRunningTasksThenDisablesKey(t *testing.T) {
	service, clock, _ := newTestService(t, goodUsage)
	poll(t, service, "", nil, 0)
	if err := service.Start(nil); err != nil {
		t.Fatal(err)
	}
	first := poll(t, service, "", nil, 1)
	if err := service.SetPaused(true); err != nil {
		t.Fatal(err)
	}
	if paused := poll(t, service, first.SetID, leases(first), 1); len(paused.Assignments) != 0 || len(paused.Cancel) != 0 {
		t.Fatalf("paused = %+v", paused)
	}
	service.advance()
	if !service.KeyValid(first.Key) {
		t.Fatal("a running task still needs the key")
	}
	_ = service.Report(Report{Lease: first.Assignments[0].Lease, Outcome: OutcomePass, SessionID: "codex:1"})
	service.advance()
	if service.KeyValid(first.Key) {
		t.Fatal("a drained pause must disable the key")
	}
	clock.advance(time.Minute)
	if err := service.SetPaused(false); err != nil {
		t.Fatal(err)
	}
	if resumed := poll(t, service, first.SetID, nil, 1); resumed.Key == "" || len(resumed.Assignments) != 1 {
		t.Fatalf("resumed = %+v", resumed)
	}
}

func TestSilentRunnerDisablesKey(t *testing.T) {
	service, clock, _ := newTestService(t, goodUsage)
	poll(t, service, "", nil, 0)
	if err := service.Start(nil); err != nil {
		t.Fatal(err)
	}
	first := poll(t, service, "", nil, 1)
	clock.advance(runnerLostAfter + time.Second)
	service.advance()
	if service.KeyValid(first.Key) {
		t.Fatal("the key must expire when the runner disappears")
	}
}

func TestCostLimitStopsSet(t *testing.T) {
	service, clock, _ := newTestService(t, goodUsage)
	settings := testSettings()
	settings.MaxCostUSD = 0.5
	if err := service.UpdateSettings(settings); err != nil {
		t.Fatal(err)
	}
	poll(t, service, "", nil, 0)
	if err := service.Start(nil); err != nil {
		t.Fatal(err)
	}
	first := poll(t, service, "", nil, 1)
	_ = service.Report(Report{Lease: first.Assignments[0].Lease, Outcome: OutcomePass, SessionID: "codex:1"})
	clock.advance(settleDelay)
	service.settle(context.Background())
	service.advance()
	if set := service.Results().Sets[0]; set.State != SetCancelled || set.Reason != "cost_limit" {
		t.Fatalf("set = %+v", set)
	}
}

func TestScheduleRunsOnlyScheduledTargetsAndSkipsMissedPausedRun(t *testing.T) {
	service, clock, _ := newTestService(t, goodUsage)
	next := *service.Status().NextRunAt
	if want := time.Date(2026, 12, 27, 2, 0, 0, 0, time.UTC); !next.Equal(want) {
		t.Fatalf("next = %s, want %s", next, want)
	}
	_ = service.SetPaused(true)
	clock.now = next.Add(time.Hour)
	service.advance()
	if service.Status().Active != nil {
		t.Fatal("a paused schedule started")
	}
	_ = service.SetPaused(false)
	next = *service.Status().NextRunAt
	if !next.After(clock.now) {
		t.Fatalf("resume kept the missed run: %s", next)
	}
	clock.now = next
	service.advance()
	if service.Status().Active != nil {
		t.Fatal("a set started before any runner connected")
	}
	poll(t, service, "", nil, 0)
	service.advance()
	active := service.Status().Active
	if active == nil || active.Total != 2 || active.Trigger != "schedule" {
		t.Fatalf("active = %+v", active)
	}
	if got := *service.Status().NextRunAt; !got.Equal(next.AddDate(0, 0, 7)) {
		t.Fatalf("following run = %s", got)
	}
}

func TestNextOccurrenceKeepsLocalTimeAcrossDST(t *testing.T) {
	settings := defaultSettings()
	settings.TimeZone, settings.IntervalDays = "America/New_York", 7
	location, _ := time.LoadLocation("America/New_York")
	start := time.Date(2026, 3, 4, 2, 0, 0, 0, location)
	next := settings.nextOccurrence(start, start, 7).In(location)
	if next.Hour() != 2 || next.Day() != 11 {
		t.Fatalf("next = %s", next)
	}
}

func TestAssess(t *testing.T) {
	good, bad, slight := Score{18, 24}, Score{8, 24}, Score{14, 24}
	tests := []struct {
		name   string
		scores []Score
		want   string
	}{
		{"too few sets", []Score{good, bad}, StatusCollecting},
		{"stable", []Score{good, good, good, good}, StatusNormal},
		{"one bad set of two is not enough to be a drop", []Score{good, good, good, bad}, StatusWatch},
		{"two bad sets", []Score{good, good, bad, bad}, StatusDrop},
		{"small fall is noise", []Score{good, good, slight, good}, StatusNormal},
		{"improvement", []Score{bad, bad, good, good}, StatusNormal},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := assess(test.scores, 30); got.Status != test.want {
				t.Fatalf("status = %s, want %s (%+v)", got.Status, test.want, got)
			}
		})
	}
}

func TestFisherLowerMatchesKnownValue(t *testing.T) {
	// Fisher's tea-tasting table [[1,3],[3,1]]: P(X<=1) = 17/70.
	if got := fisherLower(1, 4, 3, 4); math.Abs(got-17.0/70) > 1e-9 {
		t.Fatalf("p = %v", got)
	}
	if got := fisherLower(4, 4, 4, 4); math.Abs(got-1) > 1e-9 {
		t.Fatalf("p = %v", got)
	}
}

func TestPublicLabelMatches(t *testing.T) {
	tests := []struct {
		label, model, effort string
		want                 bool
	}{
		{"Opus 5.6 (high)", "claude-opus-5-6", "high", true},
		{"GPT-6.2 Sol (high)", "gpt-6.2-sol", "high", true},
		{"GPT-6.2 Sol (high)", "gpt-6.2-sol", "xhigh", false},
		{"Opus 5.6 (high)", "claude-opus-5-5", "high", false},
		{"GPT-6.2 Sol (high)", "gpt-6.3-astra", "high", false},
		{"Opus 5 (high)", "claude-opus-5-6", "high", false},
		{"Opus 5.6", "claude-opus-5-6", "high", false},
	}
	for _, test := range tests {
		if got := publicLabelMatches(test.label, Target{Model: test.model, Effort: test.effort}); got != test.want {
			t.Errorf("%s vs %s@%s = %v", test.label, test.model, test.effort, got)
		}
	}
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestPublicFeedRespectsRequestLimit(t *testing.T) {
	calls, status := 0, http.StatusInternalServerError
	body := `{"trackers":[{"id":"codex","model":"GPT-6.2 Sol (high)","date":"2026-12-26","daily":{"pass_rate":0.58,"passed":29,"graded":50},"url":"javascript:alert(1)"}]}`
	service, clock, _ := newTestService(t, nil)
	service.options.HTTPClient = &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.Header.Get("User-Agent") != publicFeedUserAgent {
			t.Errorf("user agent = %q", r.Header.Get("User-Agent"))
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}
	service.refreshPublic(context.Background())
	service.refreshPublic(context.Background())
	if calls != 1 || service.Results().PublicError == "" {
		t.Fatalf("calls = %d, error = %q", calls, service.Results().PublicError)
	}
	clock.advance(publicFeedRetry)
	status = http.StatusOK
	service.refreshPublic(context.Background())
	clock.advance(publicFeedRetry)
	service.refreshPublic(context.Background())
	results := service.Results()
	if calls != 2 || len(results.Public) != 1 || results.PublicError != "" || results.Public[0].URL != "" {
		t.Fatalf("calls = %d, results = %+v", calls, results.Public)
	}
	if results.Targets[0].PublicLabel != "GPT-6.2 Sol (high)" || results.Targets[1].PublicLabel != "" {
		t.Fatalf("targets = %+v", results.Targets)
	}
}

func TestModelEntryRunsEachEffortOnSelectedProviders(t *testing.T) {
	service, _, _ := newTestService(t, goodUsage)
	settings := testSettings()
	settings.Models = []ModelEntry{{Model: "claude-opus-5-6", Providers: []string{"Kiro", "claude", "kiro"}, Efforts: []string{"xhigh", "medium", "xhigh"}}}
	if err := service.UpdateSettings(settings); err != nil {
		t.Fatal(err)
	}
	poll(t, service, "", nil, 0)
	if err := service.Start(nil); err != nil {
		t.Fatal(err)
	}
	poll(t, service, "", nil, 1)
	ids := []string{}
	for _, target := range service.Results().Sets[0].Targets {
		ids = append(ids, target.Target.ID)
	}
	if !slices.Equal(ids, []string{"claude,kiro/claude-opus-5-6@medium", "claude,kiro/claude-opus-5-6@xhigh"}) {
		t.Fatalf("targets = %v", ids)
	}
	for provider, want := range map[string]bool{"claude": true, "Kiro": true, "antigravity": false} {
		if service.Policy().Allows(provider, "x") != want {
			t.Errorf("%s allowed = %v", provider, !want)
		}
	}
}

func TestSettingsValidation(t *testing.T) {
	service, _, _ := newTestService(t, nil)
	mutations := map[string]func(*Settings){
		"effort":      func(s *Settings) { s.Models[0].Efforts = []string{"huge"} },
		"no effort":   func(s *Settings) { s.Models[0].Efforts = nil },
		"duplicate":   func(s *Settings) { s.Models = append(s.Models, s.Models[0]) },
		"interval":    func(s *Settings) { s.IntervalDays = 0 },
		"time":        func(s *Settings) { s.StartTime = "25:00" },
		"zone":        func(s *Settings) { s.TimeZone = "Mars/Base" },
		"tasks":       func(s *Settings) { s.TaskCount = 51 },
		"concurrency": func(s *Settings) { s.Concurrency = 9 },
		"cost":        func(s *Settings) { s.MaxCostUSD = math.NaN() },
	}
	for name, mutate := range mutations {
		settings := testSettings()
		mutate(&settings)
		if err := service.UpdateSettings(settings); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	failure := fmt.Errorf("no key")
	service.options.EnsureKey = func() error { return failure }
	if err := service.UpdateSettings(testSettings()); !errors.Is(err, failure) {
		t.Fatalf("err = %v", err)
	}
}

func TestRunnerTokenReplacement(t *testing.T) {
	service, _, _ := newTestService(t, nil)
	if service.AuthenticateRunner("") == nil {
		t.Fatal("an unpaired service accepted a runner")
	}
	first, err := service.CreateRunnerToken()
	if err != nil || service.AuthenticateRunner(first) != nil {
		t.Fatalf("token rejected: %v", err)
	}
	second, _ := service.CreateRunnerToken()
	if service.AuthenticateRunner(first) == nil || service.AuthenticateRunner(second) != nil {
		t.Fatal("a new token must replace the old one")
	}
	if err = service.UpdateSettings(testSettings()); err != nil {
		t.Fatal(err)
	}
	poll(t, service, "", nil, 0)
	if err = service.Start(nil); err != nil {
		t.Fatal(err)
	}
	key := poll(t, service, "", nil, 1).Key
	if !service.KeyValid(key) {
		t.Fatal("the runner got no valid key")
	}
	if _, err = service.CreateRunnerToken(); err != nil || service.KeyValid(key) {
		t.Fatalf("the replaced runner keeps a valid benchmark key: %v", err)
	}
}

func TestHistoryIsBounded(t *testing.T) {
	service, clock, _ := newTestService(t, nil)
	poll(t, service, "", nil, 0)
	if err := service.UpdateSettings(testSettings()); err != nil {
		t.Fatal(err)
	}
	service.doc.Sets = make([]*Set, keptSets)
	for index := range service.doc.Sets {
		service.doc.Sets[index] = &Set{ID: "old", State: SetCompleted}
	}
	clock.advance(time.Minute)
	if err := service.Start(nil); err != nil || len(service.doc.Sets) != keptSets || service.activeLocked() == nil {
		t.Fatalf("sets = %d, %v", len(service.doc.Sets), err)
	}
}

func TestAntigravityTasksRunAloneAndMatchUsageByTime(t *testing.T) {
	var sessions []string
	var from, to time.Time
	service, clock, _ := newTestService(t, func(_ context.Context, session string, start, end time.Time) (Usage, error) {
		sessions, from, to = append(sessions, session), start, end
		return Usage{Requests: 1}, nil
	})
	settings := testSettings()
	settings.Models = []ModelEntry{{Model: "gemini-4-neon-high", Efforts: []string{"high"}}}
	if err := service.UpdateSettings(settings); err != nil {
		t.Fatal(err)
	}
	poll(t, service, "", nil, 0)
	if err := service.Start(nil); err != nil {
		t.Fatal(err)
	}
	response := poll(t, service, "", nil, 5)
	started := clock.now
	if len(response.Assignments) != 1 {
		t.Fatalf("assignments = %d", len(response.Assignments))
	}
	clock.advance(time.Minute)
	if again := poll(t, service, response.SetID, leases(response), 5); len(again.Assignments) != 0 {
		t.Fatal("a second task overlapped the first")
	}
	_ = service.Report(Report{Lease: response.Assignments[0].Lease, Outcome: OutcomeFail})
	ended := clock.now
	clock.advance(settleDelay)
	service.settle(context.Background())
	if len(sessions) != 1 || sessions[0] != "" || !from.Equal(started) || !to.Equal(ended) {
		t.Fatalf("usage read = %v %s-%s", sessions, from, to)
	}
	if attempt := service.doc.Sets[0].Attempts[0]; attempt.State != AttemptDone || attempt.Outcome != OutcomeFail {
		t.Fatalf("attempt = %+v", attempt)
	}
}

func TestModelWithoutCredentialIsSkippedAtEveryEffort(t *testing.T) {
	service, clock, _ := newTestService(t, goodUsage)
	settings := testSettings()
	settings.Models = []ModelEntry{
		{Model: "gpt-6.3-astra", Providers: []string{"codex"}, Efforts: []string{"medium", "high"}},
		{Model: "claude-opus-5-6", Efforts: []string{"high"}},
	}
	if err := service.UpdateSettings(settings); err != nil {
		t.Fatal(err)
	}
	state := map[string]Availability{"gpt-6.3-astra": AvailableSoon}
	service.options.Availability = func(_ context.Context, model string, policy *Policy) Availability {
		if model == "gpt-6.3-astra" && !slices.Equal(policy.Providers, []string{"codex"}) {
			t.Errorf("policy = %+v", policy)
		}
		return state[model]
	}
	poll(t, service, "", nil, 0)
	if err := service.Start(nil); err != nil {
		t.Fatal(err)
	}
	expect := func(step string, count int, model string) PollResponse {
		t.Helper()
		response := poll(t, service, "", nil, 1)
		if len(response.Assignments) != count || (count > 0 && response.Assignments[0].Model != model) || (count == 0 && response.Key != "") {
			t.Fatalf("%s: %+v", step, response)
		}
		return response
	}
	expect("short cooldown", 0, "")
	clock.advance(skipAfter * 5)
	expect("a short cooldown never skips", 0, "")
	state["gpt-6.3-astra"] = Available
	lease := leases(expect("recovered", 1, "gpt-6.3-astra"))[0]
	if err := service.Report(Report{Lease: lease, Outcome: OutcomePass, SessionID: "codex:1"}); err != nil {
		t.Fatal(err)
	}
	clock.advance(settleDelay)
	service.settle(context.Background())
	state["gpt-6.3-astra"] = Unavailable
	expect("grace period", 0, "")
	clock.advance(skipAfter - time.Second)
	expect("still in the grace period", 0, "")
	clock.advance(time.Second)
	expect("next model", 1, "claude-opus-5-6")

	targets := service.Status().Active.Targets
	for index, want := range []TargetProgress{{Total: 2, Done: 2, Passed: 1, Invalid: 1, Skipped: 1}, {Total: 2, Done: 2, Invalid: 2, Skipped: 2}, {Total: 2, Running: 1}} {
		want.Target = targets[index].Target
		if !reflect.DeepEqual(targets[index], want) {
			t.Errorf("target %d = %+v", index, targets[index])
		}
	}
	logs := service.Logs(LogQuery{Result: "skipped", Page: 1, PageSize: 50})
	if logs.Total != 2 || logs.Entries[0].Case != "" || logs.Entries[0].Reason != ReasonNoCredential || logs.Entries[0].ID == logs.Entries[1].ID || logs.Totals.Invalid != 0 {
		t.Errorf("logs = %+v", logs)
	}
}

func TestSuiteChangeEndsTheRun(t *testing.T) {
	service, _, _ := newTestService(t, goodUsage)
	poll(t, service, "", nil, 0)
	if err := service.Start(nil); err != nil {
		t.Fatal(err)
	}
	first := poll(t, service, "", nil, 1)
	response, err := service.Poll(context.Background(), PollRequest{Host: "box", SuiteRevision: "rev+new", Cases: []string{"b", "c"},
		SetID: first.SetID, Running: leases(first), FreeSlots: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Assignments) != 0 || len(response.Cancel) != 1 || service.KeyValid(first.Key) {
		t.Errorf("the old run went on: %+v", response)
	}
	if set := service.Results().Sets[0]; set.State != SetCancelled || set.Reason != "suite_changed" {
		t.Errorf("set = %+v", set)
	}
}
