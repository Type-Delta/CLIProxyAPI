package timeline

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
)

type sourceTestResults []benchmark.SetResult

func (r sourceTestResults) Results() benchmark.Results {
	return benchmark.Results{Sets: r}
}

func TestBenchmarkTimelineEvents(t *testing.T) {
	ctx := context.Background()
	start := time.Date(2026, time.June, 1, 17, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	reader := sourceTestResults{
		{ID: "one", State: benchmark.SetCancelled, StartedAt: start, EndedAt: &end,
			TaskCount: 40, Repeats: 1, SuiteRevision: "v1",
			Targets: []benchmark.TargetResult{
				{Target: benchmark.Target{ID: "alpha@high", Model: "alpha"}, Score: benchmark.Score{Graded: 20, Passed: 10}, TotalCostUSD: 2.50},
			}},
		{ID: "two", State: benchmark.SetRunning, StartedAt: end,
			TaskCount: 80, Repeats: 2, SuiteRevision: "v2",
			Targets: []benchmark.TargetResult{
				{Target: benchmark.Target{ID: "codex/beta@low", Model: "beta", Providers: []string{"codex"}}},
				{Target: benchmark.Target{ID: "codex/beta@high", Model: "beta", Providers: []string{"codex"}}},
			}},
	}
	source := NewBenchmarkSource(reader)
	events, err := source.Events(ctx)
	if err != nil || len(events) != 4 {
		t.Fatalf("unexpected benchmark events: %+v, %v", events, err)
	}
	one, two, config, suite := events[0], events[1], events[2], events[3]
	if one.Ongoing || one.End == nil || *one.End != end || one.Severity != SeverityWarning ||
		one.Stats["scored_tasks"] != 20 || one.Stats["passed"] != 10 || one.Stats["cost_usd"] != 2.50 {
		t.Fatalf("unexpected finished run: %+v", one)
	}
	if !two.Ongoing || two.End != nil || two.Subject.RunID != "two" || two.Stats["models"] != 1 ||
		!slices.Equal(two.Subject.Models, []string{"beta"}) || !slices.Equal(two.Subject.Providers, []string{"codex"}) {
		t.Fatalf("unexpected running set: %+v", two)
	}
	want := []Change{
		{Field: "task_count", Before: "40", After: "80"}, {Field: "repeats", Before: "1", After: "2"},
		{Field: "target", Before: "alpha@high"}, {Field: "target", After: "codex/beta@high"}, {Field: "target", After: "codex/beta@low"},
	}
	if config.Kind != KindBenchmarkConfig || config.Start != end || !slices.Equal(config.Changes, want) ||
		suite.Kind != KindBenchmarkSuite || suite.Start != end || suite.Changes[0].After != "v2" {
		t.Fatalf("unexpected benchmark changes: %+v", events[2:])
	}
	if coverage := source.Coverage(ctx); !coverage.Available || !coverage.Since.Equal(start) {
		t.Fatalf("unexpected coverage: %+v", coverage)
	}
}
