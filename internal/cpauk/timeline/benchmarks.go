package timeline

import (
	"context"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
)

type BenchmarkResultsReader interface {
	Results() benchmark.Results
}

type benchmarkSource struct {
	reader BenchmarkResultsReader
}

func NewBenchmarkSource(reader BenchmarkResultsReader) Source {
	return benchmarkSource{reader: reader}
}

func (s benchmarkSource) Coverage(ctx context.Context) Coverage {
	coverage := Coverage{Source: "benchmarks", Available: s.reader != nil && ctx.Err() == nil}
	if coverage.Available {
		for _, set := range s.reader.Results().Sets {
			start := set.StartedAt.UTC()
			if coverage.Since == nil || start.Before(*coverage.Since) {
				coverage.Since = &start
			}
		}
	}
	return coverage
}

func (s benchmarkSource) Events(ctx context.Context) ([]Event, error) {
	if err := ctx.Err(); err != nil || s.reader == nil {
		return nil, err
	}
	sets := s.reader.Results().Sets
	events := make([]Event, 0, len(sets))
	for i, set := range sets {
		run := Event{ID: string(KindBenchmarkRun) + ":" + set.ID, Class: ClassBenchmark, Kind: KindBenchmarkRun,
			Start: set.StartedAt.UTC(), Origin: OriginAutomatic, Precision: PrecisionExact, Severity: SeverityInfo,
			Title: "Benchmark run", Ongoing: set.State == benchmark.SetRunning, Subject: Subject{RunID: set.ID}}
		if !run.Ongoing && set.EndedAt != nil {
			end := set.EndedAt.UTC()
			run.End = &end
		}
		if set.State == benchmark.SetCancelled || set.State == benchmark.SetFailed {
			run.Severity = SeverityWarning
		}
		var graded, passed int
		var cost float64
		for _, target := range set.Targets {
			run.Subject.Models = append(run.Subject.Models, bareModelID(target.Target.Model))
			run.Subject.Providers = append(run.Subject.Providers, target.Target.Providers...)
			graded += target.Graded
			passed += target.Passed
			cost += target.TotalCostUSD
		}
		run.Subject.Models = orderedStrings(run.Subject.Models)
		run.Subject.Providers = orderedStrings(run.Subject.Providers)
		run.Stats = map[string]float64{"scored_tasks": float64(graded), "passed": float64(passed), "cost_usd": cost, "models": float64(len(run.Subject.Models))}
		events = append(events, run)

		if i == 0 {
			continue
		}
		previous := sets[i-1]
		if changes := benchmarkConfigChanges(previous, set); len(changes) != 0 {
			events = append(events, benchmarkChange(run.Subject, run.Start, KindBenchmarkConfig, "Benchmark configuration changed", changes))
		}
		if previous.SuiteRevision != set.SuiteRevision {
			changes := []Change{{Field: "suite_revision", Before: previous.SuiteRevision, After: set.SuiteRevision}}
			events = append(events, benchmarkChange(run.Subject, run.Start, KindBenchmarkSuite, "Benchmark suite changed", changes))
		}
	}
	return events, nil
}

func benchmarkChange(subject Subject, at time.Time, kind Kind, title string, changes []Change) Event {
	return Event{ID: string(kind) + ":" + subject.RunID, Class: ClassBenchmark, Kind: kind, Start: at,
		Origin: OriginAutomatic, Precision: PrecisionExact, Severity: SeverityInfo, Title: title, Subject: subject, Changes: changes}
}

func benchmarkConfigChanges(old, current benchmark.SetResult) []Change {
	var changes []Change
	for _, count := range []struct {
		field         string
		before, after int
	}{{"task_count", old.TaskCount, current.TaskCount}, {"repeats", old.Repeats, current.Repeats}} {
		if count.before != count.after {
			changes = append(changes, Change{Field: count.field, Before: strconv.Itoa(count.before), After: strconv.Itoa(count.after)})
		}
	}
	before, after := make(map[string]bool), make(map[string]bool)
	for _, target := range old.Targets {
		before[target.Target.ID] = true
	}
	for _, target := range current.Targets {
		after[target.Target.ID] = true
	}
	for _, id := range slices.Sorted(maps.Keys(before)) {
		if !after[id] {
			changes = append(changes, Change{Field: "target", Before: id})
		}
	}
	for _, id := range slices.Sorted(maps.Keys(after)) {
		if !before[id] {
			changes = append(changes, Change{Field: "target", After: id})
		}
	}
	return changes
}
