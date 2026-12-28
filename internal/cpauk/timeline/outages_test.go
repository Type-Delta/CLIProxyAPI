package timeline

import (
	"context"
	"fmt"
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
			var got []string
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
			if !slices.Equal(got, tt.want) {
				t.Fatalf("got  %q\nwant %q", got, tt.want)
			}
		})
	}
}
