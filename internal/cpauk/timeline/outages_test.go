package timeline

import (
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/backend"
)

func TestOutageDetector(t *testing.T) {
	start := time.Date(2026, time.December, 10, 12, 0, 0, 0, time.UTC)
	at := func(minute int) time.Time { return start.Add(time.Duration(minute) * time.Minute) }
	answers := func(ok bool, provider string, minutes ...int) (result []sourceTestAnswer) {
		for _, minute := range minutes {
			result = append(result, sourceTestAnswer{at: at(minute), provider: provider, ok: ok})
		}
		return result
	}
	// Every failure reaches the overload detector as well.
	bucket := func(minute int, provider, class string, attempts, failed int64) backend.FailureBucket {
		return backend.FailureBucket{Start: at(minute), Provider: provider, Attempts: attempts,
			Failures: map[string]int64{class: failed}, Models: map[string][]string{class: {"m"}}}
	}
	const down = "provider.unavailable"
	every5 := func(from, to int) (minutes []int) {
		for ; from <= to; from += 5 {
			minutes = append(minutes, from)
		}
		return minutes
	}

	for _, tt := range []struct {
		name    string
		answers [][]sourceTestAnswer
		buckets []backend.FailureBucket
		runs    []int
		want    []string
	}{
		{name: "too few errors", answers: [][]sourceTestAnswer{answers(false, "a", 1, 3, 5, 9)}},
		{name: "too short", answers: [][]sourceTestAnswer{answers(false, "a", 1, 2, 3, 4, 5, 5)}},
		{name: "a success in between", answers: [][]sourceTestAnswer{answers(false, "a", 1, 2, 3, 4, 7, 8, 9, 12), answers(true, "a", 5)}},
		{name: "a success of another provider", answers: [][]sourceTestAnswer{answers(false, "a", 1, 2, 3, 4, 7), answers(true, "b", 5), answers(true, "a", 20)},
			want: []string{"provider.outage a 1-7 failed 5"}},
		{name: "still going on", answers: [][]sourceTestAnswer{answers(false, "a", 81, 82, 83, 84, 88)}, want: []string{"provider.outage a 81-now failed 5"}},
		{name: "silence ends it", answers: [][]sourceTestAnswer{answers(false, "a", 1, 2, 3, 4, 7)}, want: []string{"provider.outage a 1-7 failed 5"}},
		{name: "single errors over a day", answers: [][]sourceTestAnswer{answers(false, "a", 1, 100, 200, 300, 400, 500)}, runs: []int{600}},
		{name: "runs close together are one outage, and one long after is another",
			answers: [][]sourceTestAnswer{answers(false, "a", 1, 2, 3, 4, 7, 20, 21, 22, 23, 26, 27), answers(true, "a", 10, 30, 80), answers(false, "a", 60, 61, 62, 63, 70)},
			want:    []string{"provider.outage a 1-27 failed 11", "provider.outage a 60-70 failed 5"}},
		{name: "found the same way in several scans", runs: []int{15, 20, 25, 30, 35, 40, 45, 100},
			answers: [][]sourceTestAnswer{answers(false, "a", 1, 2, 3, 4, 7, 20, 21, 22, 23, 26, 27), answers(true, "a", 10, 30, 80), answers(false, "a", 60, 61, 62, 63, 70)},
			want:    []string{"provider.outage a 1-27 failed 11", "provider.outage a 60-70 failed 5"}},
		{name: "it takes over from an overload",
			answers: [][]sourceTestAnswer{answers(true, "a", 0, 5, 10, 50), answers(false, "a", 16, 18, 20, 22, 24, 26, 28)},
			buckets: []backend.FailureBucket{bucket(0, "a", down, 10, 5), bucket(5, "a", down, 10, 5), bucket(10, "a", down, 10, 5),
				bucket(15, "a", down, 5, 5), bucket(20, "a", down, 5, 5), bucket(25, "a", down, 5, 5),
				bucket(50, "a", down, 10, 5), bucket(55, "a", down, 10, 5)},
			want: []string{"provider.overload a 0-15 failed 15", "provider.outage a 16-28 failed 7", "provider.overload a 50-now failed 10"}},
		{name: "an overload recorded before the outage was certain is taken back", runs: []int{20, 25, 30, 100},
			answers: [][]sourceTestAnswer{answers(false, "a", 1, 4, 5, 9, 11, 14), answers(true, "a", 40)},
			buckets: []backend.FailureBucket{bucket(0, "a", down, 5, 5), bucket(5, "a", down, 5, 5), bucket(10, "a", down, 5, 5)},
			want:    []string{"provider.outage a 1-14 failed 6"}},
		{name: "the network of CPA is down",
			answers: [][]sourceTestAnswer{answers(false, "a", 1, 2, 3, 4, 8), answers(false, "b", 1, 2, 3, 4, 8)},
			buckets: []backend.FailureBucket{bucket(0, "a", "cpa.network", 4, 4), bucket(0, "b", "cpa.network", 4, 4),
				bucket(5, "a", "cpa.network", 4, 4), bucket(5, "b", "cpa.network", 4, 4)},
			want: []string{"cpa.network_issue a,b 0-now failed 16"}},
		{name: "an overload that ended before the outage was certain is taken back", runs: every5(5, 300),
			answers: [][]sourceTestAnswer{answers(false, "a", 1, 31, 61, 91, 121)},
			buckets: []backend.FailureBucket{bucket(5, "a", down, 10, 5), bucket(10, "a", down, 10, 5)},
			want:    []string{"provider.outage a 1-121 failed 5"}},
		{name: "a later network issue leaves an earlier outage alone", runs: every5(5, 200),
			answers: [][]sourceTestAnswer{answers(false, "a", 1, 3, 5, 7, 9, 21, 23, 25, 27, 29), answers(false, "b", 21, 23, 25, 27, 29)},
			buckets: []backend.FailureBucket{bucket(20, "a", "cpa.network", 5, 5), bucket(20, "b", "cpa.network", 5, 5),
				bucket(25, "a", "cpa.network", 5, 5), bucket(25, "b", "cpa.network", 5, 5)},
			want: []string{"provider.outage a 1-9 failed 5", "cpa.network_issue a,b 20-now failed 20"}},
		{name: "errors right before a network issue belong to it",
			answers: [][]sourceTestAnswer{answers(false, "a", 9, 10, 11, 12, 14, 16, 18, 21, 23)},
			buckets: []backend.FailureBucket{bucket(15, "a", "cpa.network", 5, 5), bucket(15, "b", "cpa.network", 5, 5),
				bucket(20, "a", "cpa.network", 5, 5), bucket(20, "b", "cpa.network", 5, 5)},
			want: []string{"cpa.network_issue a,b 15-now failed 20"}},
		{name: "runs exactly 15 minutes apart are two outages",
			answers: [][]sourceTestAnswer{answers(false, "a", 1, 2, 3, 4, 6, 21, 22, 23, 24, 26), answers(true, "a", 10, 30)},
			want:    []string{"provider.outage a 1-6 failed 5", "provider.outage a 21-26 failed 5"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			reader := &sourceTestFailureReader{first: start, buckets: tt.buckets, answers: slices.Concat(tt.answers...)}
			slices.SortStableFunc(reader.answers, func(a, b sourceTestAnswer) int { return a.at.Compare(b.at) })
			journal := newSourceTestJournal()
			runs := tt.runs
			if len(runs) == 0 {
				runs = []int{100}
			}
			for _, minute := range runs {
				recorder := NewIncidentRecorder(journal, reader, func() time.Time { return at(minute) })
				if err := recorder.Run(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			got := describeIncidents(t, journal, start)
			if !slices.Equal(got, tt.want) {
				t.Fatalf("got  %q\nwant %q", got, tt.want)
			}
		})
	}
}

func describeIncidents(t *testing.T, journal Journal, start time.Time) (got []string) {
	t.Helper()
	for _, event := range journal.Select(func(*Event) bool { return true }) {
		end := "now"
		if event.End != nil {
			end = fmt.Sprint(event.End.Sub(start).Minutes())
		}
		if event.Ongoing != (event.End == nil) {
			t.Fatalf("ongoing event with an end: %+v", event)
		}
		got = append(got, fmt.Sprintf("%s %s %v-%s failed %v", event.Kind, strings.Join(event.Subject.Providers, ","),
			event.Start.Sub(start).Minutes(), end, event.Stats["failed"]))
	}
	return got
}

// A success is stored when the request ends, under the time it began.
func TestIncidentScansCorrectThemselves(t *testing.T) {
	start := time.Date(2026, time.December, 10, 12, 0, 0, 0, time.UTC)
	at := func(minute int) time.Time { return start.Add(time.Duration(minute) * time.Minute) }
	reader := &sourceTestFailureReader{first: start}
	for _, minute := range []int{1, 2, 4, 6, 8} {
		reader.answers = append(reader.answers, sourceTestAnswer{at: at(minute), provider: "a"})
	}
	journal, err := openJournal(filepath.Join(t.TempDir(), "timeline.json"), func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	scan := func(minute int, journal Journal) error {
		return NewIncidentRecorder(journal, reader, func() time.Time { return at(minute) }).Run(context.Background())
	}
	if err := scan(20, journal); err != nil {
		t.Fatal(err)
	}
	revision := journal.revision
	if err := scan(25, journal); err != nil {
		t.Fatal(err)
	}
	if got := describeIncidents(t, journal, start); !slices.Equal(got, []string{"provider.outage a 1-now failed 5"}) || journal.revision != revision {
		t.Fatalf("got %q at revision %d, want the outage unchanged at %d", got, journal.revision, revision)
	}
	reader.answers = slices.Insert(reader.answers, 2, sourceTestAnswer{at: at(3), provider: "a", ok: true})
	if err := scan(200, journal); err != nil {
		t.Fatal(err)
	}
	if got := describeIncidents(t, journal, start); len(got) != 0 {
		t.Fatalf("the outage was not taken back: %q", got)
	}

	// Events and progress are saved together or not at all.
	reader.answers = slices.DeleteFunc(reader.answers, func(answer sourceTestAnswer) bool { return answer.ok })
	failing := newSourceTestJournal()
	failing.failCommit = true
	if err := scan(20, failing); err == nil || len(failing.events)+len(failing.state) != 0 {
		t.Fatalf("a failed write left something behind: %v, %+v", err, failing.events)
	}
}

// However traffic looks, scanning it as it arrives finds what one scan of everything finds.
func TestIncidentScansMatchBackfill(t *testing.T) {
	start := time.Date(2026, time.December, 1, 0, 0, 0, 0, time.UTC)
	const minutes = 40 * 60
	kinds := make(map[Kind]int)
	for seed := range uint64(15) {
		random := rand.New(rand.NewPCG(seed, 1))
		reader := &sourceTestFailureReader{first: start}
		buckets := make(map[string]*backend.FailureBucket)
		trouble, until := map[string]string{}, map[string]int{}
		for minute := range minutes {
			for _, provider := range []string{"a", "b"} {
				if minute >= until[provider] {
					trouble[provider] = []string{"", "", "", "outage", "overload", "network"}[random.IntN(6)]
					until[provider] = minute + 5 + random.IntN(150)
				}
				state := trouble[provider]
				if trouble["a"] == "network" {
					state = "network"
				}
				for range random.IntN(4) {
					class := ""
					switch {
					case state == "outage" && random.IntN(40) != 0, state == "overload" && random.IntN(2) == 0:
						class = "provider.unavailable"
					case state == "network" && random.IntN(10) != 0:
						class = "cpa.network"
					}
					when := start.Add(time.Duration(minute)*time.Minute + time.Duration(random.IntN(60))*time.Second)
					reader.answers = append(reader.answers, sourceTestAnswer{at: when, provider: provider, ok: class == ""})
					period := when.Truncate(incidentBucketWidth)
					key := fmt.Sprint(period.Unix(), provider)
					if buckets[key] == nil {
						buckets[key] = &backend.FailureBucket{Start: period, Provider: provider, Failures: map[string]int64{}, Models: map[string][]string{}}
					}
					buckets[key].Attempts++
					if class != "" {
						buckets[key].Failures[class]++
						buckets[key].Models[class] = []string{"m"}
					}
				}
			}
		}
		for _, bucket := range buckets {
			reader.buckets = append(reader.buckets, *bucket)
		}
		slices.SortFunc(reader.buckets, func(a, b backend.FailureBucket) int {
			return cmp.Or(a.Start.Compare(b.Start), strings.Compare(a.Provider, b.Provider))
		})
		slices.SortStableFunc(reader.answers, func(a, b sourceTestAnswer) int { return a.at.Compare(b.at) })
		run := func(step int) []string {
			journal := newSourceTestJournal()
			for minute := step; minute <= minutes; minute += step {
				now := start.Add(time.Duration(minute) * time.Minute)
				if err := NewIncidentRecorder(journal, reader, func() time.Time { return now }).Run(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			for _, event := range journal.events {
				kinds[event.Kind]++
			}
			got := describeIncidents(t, journal, start)
			slices.Sort(got)
			return got
		}
		if live, backfill := run(5), run(minutes); !slices.Equal(live, backfill) {
			t.Fatalf("seed %d\nlive     %q\nbackfill %q", seed, live, backfill)
		}
	}
	if kinds[KindOutage] == 0 || kinds[KindOverload] == 0 || kinds[KindNetwork] == 0 {
		t.Fatalf("the traffic did not cover every rule: %v", kinds)
	}
}
