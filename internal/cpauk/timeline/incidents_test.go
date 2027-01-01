package timeline

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/backend"
)

type sourceTestFailureReader struct {
	first   time.Time
	buckets []backend.FailureBucket
	scans   [][2]time.Time
	// answers holds single requests in time order; true is a success.
	answers []sourceTestAnswer
}

type sourceTestAnswer struct {
	at       time.Time
	provider string
	ok       bool
}

func (r *sourceTestFailureReader) ProviderErrors(_ context.Context, start, end time.Time) ([]backend.ProviderError, map[string]time.Time, error) {
	var result []backend.ProviderError
	successes := make(map[string]time.Time)
	for _, answer := range r.answers {
		if answer.at.Before(start) || !answer.at.Before(end) {
			continue
		}
		if answer.ok {
			successes[answer.provider] = answer.at
		} else {
			result = append(result, backend.ProviderError{At: answer.at, Provider: answer.provider, Model: "m", LastSuccess: successes[answer.provider]})
		}
	}
	return result, successes, nil
}

func (r *sourceTestFailureReader) EarliestRawEvent(context.Context) (time.Time, error) {
	return r.first, nil
}

func (r *sourceTestFailureReader) ProviderFailureBuckets(_ context.Context, start, end time.Time) ([]backend.FailureBucket, error) {
	r.scans = append(r.scans, [2]time.Time{start, end})
	var result []backend.FailureBucket
	for _, bucket := range r.buckets {
		if !bucket.Start.Before(start) && bucket.Start.Before(end) {
			result = append(result, bucket)
		}
	}
	return result, nil
}

func TestIncidentDetector(t *testing.T) {
	ctx := context.Background()
	start := time.Date(2026, time.June, 1, 0, 0, 0, 0, time.UTC)
	bucket := func(minutes int, provider string, attempts int64, class string, failed int64) backend.FailureBucket {
		return backend.FailureBucket{Start: start.Add(time.Duration(minutes) * time.Minute), Provider: provider,
			Attempts: attempts, Failures: map[string]int64{class: failed}, Models: map[string][]string{class: {provider + "-model"}}}
	}
	overload := func(minutes int) backend.FailureBucket {
		return bucket(minutes, "anthropic", 15, "provider.overloaded", 5)
	}
	healthy := func(minutes int, attempts int64) backend.FailureBucket {
		return bucket(minutes, "anthropic", attempts, "", 0)
	}
	down := func(minutes int) backend.FailureBucket {
		return bucket(minutes, "anthropic", 10, "provider.unavailable", 9)
	}

	cooling := func(minutes int, failed int64) backend.FailureBucket {
		result := bucket(minutes, "anthropic", failed, "provider.unavailable", failed)
		result.Failures["cached.other"] = 30
		return result
	}

	for _, tt := range []struct {
		name             string
		buckets          []backend.FailureBucket
		late             []backend.FailureBucket
		runs             []time.Duration
		kind             Kind
		providers        []string
		start            time.Duration
		end              time.Duration
		closed           bool
		attempts, failed float64
	}{
		{name: "a single 529", buckets: []backend.FailureBucket{bucket(0, "anthropic", 1, "provider.overloaded", 1)}},
		{name: "low traffic", buckets: []backend.FailureBucket{
			bucket(0, "anthropic", 4, "provider.overloaded", 4), bucket(5, "anthropic", 4, "provider.overloaded", 4),
			bucket(20, "anthropic", 4, "provider.timeout", 4), bucket(25, "anthropic", 4, "provider.timeout", 4),
		}},
		{name: "below the failure percentage", buckets: []backend.FailureBucket{
			bucket(0, "anthropic", 17, "provider.overloaded", 5), bucket(5, "anthropic", 17, "provider.overloaded", 5),
			bucket(20, "anthropic", 27, "provider.unavailable", 8), bucket(25, "anthropic", 27, "provider.unavailable", 8),
		}},
		{name: "ignored classes", buckets: []backend.FailureBucket{
			bucket(0, "anthropic", 20, "cached.overloaded", 20), bucket(5, "anthropic", 20, "cached.overloaded", 20),
			bucket(10, "anthropic", 20, "provider.rate_limited", 20), bucket(15, "anthropic", 20, "provider.rate_limited", 20),
			bucket(20, "anthropic", 20, "provider.quota_exhausted", 20), bucket(25, "anthropic", 20, "provider.quota_exhausted", 20),
			bucket(30, "anthropic", 20, "cached.auth_rejected", 20), bucket(35, "anthropic", 20, "cached.service_denied", 20),
		}},
		{name: "flapping provider", kind: KindOverload, providers: []string{"anthropic"}, closed: true, end: 25 * time.Minute, attempts: 75, failed: 15,
			buckets: []backend.FailureBucket{overload(0), healthy(5, 15), overload(10), healthy(15, 15), overload(20), healthy(80, 15)}},
		{name: "late data", kind: KindOverload, providers: []string{"anthropic"},
			buckets: []backend.FailureBucket{overload(0)}, late: []backend.FailureBucket{overload(5)},
			runs: []time.Duration{19 * time.Minute, 25 * time.Minute}},
		{name: "chunk boundary", kind: KindOverload, providers: []string{"anthropic"}, start: 23*time.Hour + 55*time.Minute,
			buckets: []backend.FailureBucket{healthy(0, 15), down(1435), down(1440)}, runs: []time.Duration{25 * time.Hour, 25 * time.Hour}},
		{name: "ongoing after restart", kind: KindOverload, providers: []string{"anthropic"},
			buckets: []backend.FailureBucket{down(0), down(5), healthy(25, 4), healthy(45, 4)},
			runs:    []time.Duration{20 * time.Minute, 65 * time.Minute}},
		{name: "low traffic closes after six hours", kind: KindOverload, providers: []string{"anthropic"}, closed: true,
			end: 10 * time.Minute, attempts: 20, failed: 18,
			buckets: []backend.FailureBucket{down(0), down(5), healthy(25, 4), healthy(365, 4)},
			runs:    []time.Duration{375 * time.Minute, 380 * time.Minute}},
		{name: "light healthy traffic closes after an hour", kind: KindOverload, providers: []string{"anthropic"}, closed: true,
			end: 10 * time.Minute, attempts: 20, failed: 18,
			buckets: []backend.FailureBucket{down(0), down(5), healthy(30, 4), healthy(60, 4)}},
		{name: "refused requests are no recovery", kind: KindOverload, providers: []string{"anthropic"},
			buckets: []backend.FailureBucket{down(0), down(5), bucket(30, "anthropic", 9, "provider.quota_exhausted", 9)}},
		{name: "vanished provider closes after six hours", kind: KindOverload, providers: []string{"anthropic"}, closed: true,
			end: 10 * time.Minute, attempts: 20, failed: 18,
			buckets: []backend.FailureBucket{down(0), down(5)},
			runs:    []time.Duration{375 * time.Minute, 380 * time.Minute}},

		{name: "repeated 5xx on part of the requests", kind: KindOverload, providers: []string{"anthropic"},
			buckets: []backend.FailureBucket{
				bucket(0, "anthropic", 16, "provider.unavailable", 8), bucket(5, "anthropic", 16, "provider.unavailable", 8),
			}},
		{name: "an overload with periods where nothing gets through", kind: KindOverload, providers: []string{"anthropic"}, closed: true,
			end: 20 * time.Minute, attempts: 50, failed: 28,
			buckets: []backend.FailureBucket{overload(0), overload(5), down(10), down(15), healthy(80, 15)}},
		{name: "a cooldown answers most requests of a dead provider", kind: KindOverload, providers: []string{"anthropic"},
			buckets: []backend.FailureBucket{cooling(0, 2), cooling(5, 2)}},
		{name: "replayed errors without a confirmed failure", buckets: []backend.FailureBucket{cooling(0, 1), cooling(5, 1), cooling(10, 1)}},
		{name: "one provider out of reach while another answers", kind: KindOverload, providers: []string{"anthropic"},
			buckets: []backend.FailureBucket{
				bucket(0, "anthropic", 20, "cpa.network", 20), bucket(0, "openai", 3, "", 0),
				bucket(5, "anthropic", 20, "provider.connection", 20), bucket(5, "openai", 3, "", 0),
			}},
		{name: "all-provider network loss", kind: KindNetwork, providers: []string{"anthropic", "openai"},
			buckets: []backend.FailureBucket{
				bucket(0, "anthropic", 10, "provider.connection", 9), bucket(0, "openai", 10, "provider.connection", 9),
				bucket(5, "anthropic", 10, "provider.connection", 9), bucket(5, "openai", 10, "provider.connection", 9),
			}},
		{name: "explicit CPA network loss across providers", kind: KindNetwork, providers: []string{"anthropic", "openai"},
			buckets: []backend.FailureBucket{
				bucket(0, "anthropic", 8, "cpa.network", 4), bucket(0, "openai", 8, "cpa.network", 4),
				bucket(5, "anthropic", 8, "cpa.network", 4), bucket(5, "openai", 8, "cpa.network", 4),
				// CPA's own answers and providers that got nothing but replayed errors say nothing.
				bucket(0, "cpa", 2, "client.invalid_api_key", 2), bucket(5, "xai", 0, "cached.other", 9),
			}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			reader := &sourceTestFailureReader{first: start.Add(time.Second), buckets: tt.buckets}
			journal := newSourceTestJournal()
			runs := tt.runs
			if len(runs) == 0 {
				runs = []time.Duration{2 * time.Hour}
			}
			for i, elapsed := range runs {
				now := start.Add(elapsed)
				recorder := NewIncidentRecorder(journal, reader, func() time.Time { return now })
				if err := recorder.Run(ctx); err != nil {
					t.Fatal(err)
				}
				if i == 0 && tt.closed && len(runs) > 1 {
					for _, event := range journal.events {
						if !event.Ongoing || event.End != nil {
							t.Fatalf("incident closed before the idle limit: %+v", event)
						}
					}
				}
				if i == 0 && len(tt.late) != 0 {
					if len(journal.events) != 0 || !reader.scans[0][1].Equal(start.Add(5*time.Minute)) {
						t.Fatalf("late window processed early: %+v, scans %v", journal.events, reader.scans)
					}
					reader.buckets = append(reader.buckets, tt.late...)
				}
			}
			for _, scan := range reader.scans {
				if scan[1].Sub(scan[0]) > 24*time.Hour {
					t.Fatalf("scan exceeded one day: %v", scan)
				}
			}
			if tt.kind == "" {
				if len(journal.events) != 0 {
					t.Fatalf("expected no incidents: %+v", journal.events)
				}
				return
			}
			if len(journal.events) != 1 {
				t.Fatalf("expected one incident: %+v", journal.events)
			}
			for _, event := range journal.events {
				if event.Kind != tt.kind || event.Start != start.Add(tt.start) || event.Ongoing == tt.closed ||
					!slices.Equal(event.Subject.Providers, tt.providers) || len(event.Subject.Models) != len(tt.providers) {
					t.Fatalf("unexpected incident: %+v", event)
				}
				if tt.closed && (event.End == nil || !event.End.Equal(start.Add(tt.end))) || !tt.closed && event.End != nil {
					t.Fatalf("incorrect end: %+v", event)
				}
				if network := event.Kind == KindNetwork; network != (event.Severity == SeverityCritical) {
					t.Fatalf("severity %s for %s", event.Severity, event.Kind)
				}
				if event.Stats["failed"] < 4 || event.Stats["peak_failure_rate"] <= 0 || event.Stats["peak_failure_rate"] > 1 {
					t.Fatalf("invalid incident stats: %+v", event.Stats)
				}
				if tt.attempts != 0 && (event.Stats["attempts"] != tt.attempts || event.Stats["failed"] != tt.failed) {
					t.Fatalf("want %.0f attempts and %.0f failures, got %+v", tt.attempts, tt.failed, event.Stats)
				}
			}
		})
	}
}

func TestIncidentRuleUpgradeReplacesCoveredAutomaticEvents(t *testing.T) {
	start := time.Date(2026, time.July, 1, 0, 0, 0, 0, time.UTC)
	journal := newSourceTestJournal()
	if err := journal.SaveState(incidentStateName, incidentState{RuleVersion: incidentRuleVersion - 1, ScannedUntil: start.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	ended := start.Add(-time.Hour)
	err := journal.Put(
		Event{ID: "history", Origin: OriginAutomatic, Kind: KindOverload, Start: start.Add(-time.Hour)},
		Event{ID: "stale", Origin: OriginAutomatic, Kind: KindOverload, Start: start},
		Event{ID: "manual", Origin: OriginManual, Kind: KindOverload, Start: start},
		Event{ID: "old-auth", Origin: OriginAutomatic, Kind: KindAuthRejected, Severity: SeverityCritical, Start: start.Add(-2 * time.Hour), End: &ended, Stats: map[string]float64{"failed": 2}},
		Event{ID: "old-denied", Origin: OriginAutomatic, Kind: KindServiceDenied, Severity: SeverityCritical, Start: start.Add(-2 * time.Hour), End: &ended},
	)
	if err != nil {
		t.Fatal(err)
	}
	reader := &sourceTestFailureReader{first: start}
	recorder := NewIncidentRecorder(journal, reader, func() time.Time { return start.Add(time.Hour) })
	if err := recorder.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := journal.Get("stale"); ok || len(journal.events) != 4 || reader.scans[0][0] != start {
		t.Fatalf("rule upgrade kept or removed the wrong events: %+v, scans %v", journal.events, reader.scans)
	}
	// Recorded as critical before rejected logins became warnings, and out of reach of the scan.
	auth, _ := journal.Get("old-auth")
	denied, _ := journal.Get("old-denied")
	if auth.Severity != SeverityWarning || !auth.End.Equal(ended) || auth.Stats["failed"] != 2 || denied.Severity != SeverityCritical {
		t.Fatalf("old access errors: %+v, %+v", auth, denied)
	}
}

func TestIncidentRecordsSurviveRebuildAndExpiry(t *testing.T) {
	start := time.Date(2026, time.July, 1, 0, 0, 0, 0, time.UTC)
	reader := &sourceTestFailureReader{first: start}
	for _, minute := range []int{1, 2, 4, 6, 8} {
		reader.answers = append(reader.answers, sourceTestAnswer{at: start.Add(time.Duration(minute) * time.Minute), provider: "a"})
	}
	journal, err := openJournal(filepath.Join(t.TempDir(), "timeline.json"), func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"provider.outage a 1-8 failed 5"}
	check := func(step string, now time.Time) {
		t.Helper()
		if err := NewIncidentRecorder(journal, reader, func() time.Time { return now }).Run(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := describeIncidents(t, journal, start); !slices.Equal(got, want) {
			t.Fatalf("%s: got %q", step, got)
		}
	}
	check("found", start.Add(3*time.Hour))
	var state incidentState
	if _, err := journal.LoadState(incidentStateName, &state); err != nil {
		t.Fatal(err)
	}
	state.RuleVersion--
	if err := journal.SaveState(incidentStateName, state); err != nil {
		t.Fatal(err)
	}
	check("rebuilt with new rules", start.Add(3*time.Hour))
	// CPA was off for days and the requests expired.
	reader.answers, reader.first = nil, time.Time{}
	check("nothing left", start.Add(5*24*time.Hour))
	reader.first = start.Add(5 * 24 * time.Hour)
	check("new requests", start.Add(5*24*time.Hour+time.Hour))
	check("later", start.Add(6*24*time.Hour))
}

func TestIncidentDetectorAccessErrors(t *testing.T) {
	ctx := context.Background()
	start := time.Date(2026, time.June, 1, 0, 0, 0, 0, time.UTC)
	bucket := func(minutes int, provider string, attempts int64, class string, failed int64) backend.FailureBucket {
		return backend.FailureBucket{
			Start:    start.Add(time.Duration(minutes) * time.Minute),
			Provider: provider,
			Attempts: attempts,
			Failures: map[string]int64{class: failed},
			Models:   map[string][]string{class: {provider + "-model"}},
		}
	}
	healthy := func(minutes int, provider string, attempts int64) backend.FailureBucket {
		return backend.FailureBucket{
			Start:    start.Add(time.Duration(minutes) * time.Minute),
			Provider: provider,
			Attempts: attempts,
		}
	}

	for _, tt := range []struct {
		name     string
		class    string
		wantKind Kind
		severity Severity
		buckets  []backend.FailureBucket
		runAt    time.Duration
		closed   bool
		wantEnd  time.Duration
		failed   float64
	}{
		{
			name:     "single auth_rejected triggers immediately",
			class:    "provider.auth_rejected",
			wantKind: KindAuthRejected,
			severity: SeverityWarning,
			buckets:  []backend.FailureBucket{bucket(0, "antigravity", 1, "provider.auth_rejected", 1)},
			runAt:    15 * time.Minute,
			closed:   false,
			failed:   1,
		},
		{
			name:     "service_denied groups repeats and closes after quiet time without unrelated traffic",
			class:    "provider.service_denied",
			wantKind: KindServiceDenied,
			severity: SeverityCritical,
			buckets: []backend.FailureBucket{
				bucket(0, "codex", 1, "provider.service_denied", 1),
				healthy(5, "codex", 50),
				bucket(10, "codex", 2, "provider.service_denied", 2),
			},
			runAt:   90 * time.Minute,
			closed:  true,
			wantEnd: 15 * time.Minute,
			failed:  3,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			journal := newSourceTestJournal()
			reader := &sourceTestFailureReader{first: start, buckets: tt.buckets}
			recorder := NewIncidentRecorder(journal, reader, func() time.Time { return start.Add(tt.runAt) })
			if err := recorder.Run(ctx); err != nil {
				t.Fatal(err)
			}
			if len(journal.events) != 1 {
				t.Fatalf("expected 1 event, got %d: %+v", len(journal.events), journal.events)
			}
			for _, event := range journal.events {
				if event.Kind != tt.wantKind {
					t.Fatalf("kind = %s, want %s", event.Kind, tt.wantKind)
				}
				if event.Class != ClassProvider || event.Severity != tt.severity {
					t.Fatalf("class=%s severity=%s, want provider/%s", event.Class, event.Severity, tt.severity)
				}
				if event.Ongoing == tt.closed {
					t.Fatalf("ongoing=%v, want closed=%v", event.Ongoing, tt.closed)
				}
				if tt.closed && (event.End == nil || !event.End.Equal(start.Add(tt.wantEnd))) {
					t.Fatalf("end=%v, want %v", event.End, start.Add(tt.wantEnd))
				}
				if event.Stats["failed"] != tt.failed {
					t.Fatalf("failed=%.0f, want %.0f (stats=%+v)", event.Stats["failed"], tt.failed, event.Stats)
				}
				if len(event.Subject.Providers) != 1 || len(event.Subject.Models) != 1 {
					t.Fatalf("unexpected subject: %+v", event.Subject)
				}
			}
		})
	}
}
