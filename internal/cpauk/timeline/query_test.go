package timeline

import (
	"context"
	"errors"
	"net/url"
	"slices"
	"testing"
	"time"
)

var b1Now = time.Date(2026, 11, 20, 12, 15, 0, 0, time.UTC)

func b1Query(t *testing.T, params url.Values, index bool) Query {
	t.Helper()
	query, err := ParseQuery(params, index)
	if err != nil {
		t.Fatal(err)
	}
	return query
}

func TestTimelineCursorUsesTimestampAndID(t *testing.T) {
	ctx := t.Context()
	s := b1Service(t, Options{Now: func() time.Time { return b1Now }})
	for _, id := range []string{"c", "a", "b", "d", "e"} {
		event := automatic(KindError, b1Now, "same instant")
		event.ID = id
		if err := s.Journal().Put(event); err != nil {
			t.Fatal(err)
		}
	}
	for _, order := range []string{"asc", "desc"} {
		params := url.Values{"order": {order}, "limit": {"2"}}
		var result []string
		for i := 0; i < 3; i++ {
			page := s.List(ctx, b1Query(t, params, false))
			if page.Total != 5 {
				t.Fatalf("total for %s page %d = %d", order, i, page.Total)
			}
			for _, event := range page.Events {
				result = append(result, event.ID)
			}
			if i == 2 && page.NextCursor != "" || i < 2 && page.NextCursor == "" {
				t.Fatalf("cursor for %s page %d = %q", order, i, page.NextCursor)
			}
			params.Set("cursor", page.NextCursor)
		}
		expected := []string{"a", "b", "c", "d", "e"}
		if order == "desc" {
			slices.Reverse(expected)
		}
		if !slices.Equal(result, expected) {
			t.Fatalf("%s paginated IDs = %v", order, result)
		}
	}
}

func TestTimelineIndexAndListMatchOverlap(t *testing.T) {
	s := b1Service(t, Options{Now: func() time.Time { return b1Now }})
	start := b1Now.Add(-2 * time.Hour)
	end := b1Now.Add(time.Hour)
	for _, event := range []Event{
		{ID: "past", Start: start},
		{ID: "ongoing", Start: start, Ongoing: true, Severity: SeverityCritical, Subject: Subject{Models: []string{"alpha"}}},
		{ID: "range", Start: start, End: &end, Severity: SeverityWarning, Subject: Subject{Models: []string{"alpha"}}},
		{ID: "point", Start: b1Now, Subject: Subject{Models: []string{"beta"}}},
		{ID: "future", Start: end},
	} {
		event.Kind, event.Class, event.Origin = KindError, ClassCPA, OriginAutomatic
		if err := s.Journal().Put(event); err != nil {
			t.Fatal(err)
		}
	}
	params := url.Values{
		"start": {b1Now.Format(time.RFC3339)}, "end": {b1Now.Format(time.RFC3339)},
		"model": {"alpha", "beta"}, "class": {"cpa"}, "q": {"CPA.Error"},
	}
	index := s.Index(t.Context(), b1Query(t, params, true))
	if !slices.Equal(index.Marks.ID, []string{"ongoing", "range", "point"}) ||
		!slices.Equal(index.Marks.End, []int64{-1, end.UnixMilli(), 0}) ||
		!slices.Equal(index.Marks.Severity, []int{2, 1, 0}) ||
		index.Total != 3 || !index.First.Equal(start) || !index.Last.Equal(b1Now) ||
		index.Kinds[index.Marks.Kind[0]].Kind != KindError {
		t.Fatalf("index=%+v", index)
	}
	page := s.List(t.Context(), b1Query(t, params, false))
	if page.Total != index.Total || page.Revision != index.Revision || page.Events[0].ID != "point" {
		t.Fatalf("page=%+v", page)
	}
}

func TestTimelineListFindsAnEventAtItsIndexTime(t *testing.T) {
	s := b1Service(t, Options{Now: func() time.Time { return b1Now }})
	start := b1Now.Add(444136 * time.Microsecond)
	end := start.Add(1500 * time.Microsecond)
	for _, event := range []Event{{ID: "point", Start: start}, {ID: "range", Start: start, End: &end}} {
		event.Kind, event.Class, event.Origin = KindError, ClassCPA, OriginAutomatic
		if err := s.Journal().Put(event); err != nil {
			t.Fatal(err)
		}
	}
	at := time.UnixMilli(s.Index(t.Context(), b1Query(t, nil, true)).Marks.Start[0]).UTC().Format(time.RFC3339Nano)
	page := s.List(t.Context(), b1Query(t, url.Values{"start": {at}, "end": {at}}, false))
	if page.Total != 2 {
		t.Fatalf("total=%d, want both events at %s", page.Total, at)
	}
}

type b1Source struct {
	calls  int
	broken bool
}

func (s *b1Source) Events(context.Context) ([]Event, error) {
	s.calls++
	if s.broken {
		return nil, errors.New("source temporarily down")
	}
	return []Event{{ID: "derived", Kind: KindOutage, Origin: OriginAutomatic, Start: b1Now}}, nil
}

func (s *b1Source) Coverage(context.Context) Coverage {
	return Coverage{Source: "test", Available: true}
}

func TestTimelineRetainsLastSourceSnapshotOnError(t *testing.T) {
	now := b1Now
	source := &b1Source{}
	s := b1Service(t, Options{Now: func() time.Time { return now }, Sources: []Source{source}})
	first := s.Index(t.Context(), Query{})
	next := s.List(t.Context(), Query{})
	if first.Total != 1 || next.Total != 1 || first.Revision != next.Revision || source.calls != 1 {
		t.Fatalf("first index=%+v, page=%+v, calls=%d", first, next, source.calls)
	}
	source.broken = true
	now = now.Add(30 * time.Second)
	failed := s.Index(t.Context(), Query{})
	if failed.Total != 1 || failed.Coverage[len(failed.Coverage)-1].Available || first.Revision == failed.Revision || source.calls != 2 {
		t.Fatalf("failed source index=%+v, calls=%d", failed, source.calls)
	}
	source.broken = false
	if err := s.Journal().Put(automatic(KindError, now, "journal write")); err != nil {
		t.Fatal(err)
	}
	recovered := s.Index(t.Context(), Query{})
	if recovered.Total != 2 || !recovered.Coverage[len(recovered.Coverage)-1].Available || source.calls != 3 {
		t.Fatalf("journal revision did not refresh sources: %+v, calls=%d", recovered, source.calls)
	}
}

func TestTimelineIndexNamesEverySubjectAndDateOnlyEvents(t *testing.T) {
	midnight := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	service := b1Service(t, Options{Now: func() time.Time { return midnight }})
	if err := service.Journal().Put(
		Event{ID: "exact", Kind: KindOutage, Start: midnight, Precision: PrecisionExact, Subject: Subject{Providers: []string{"claude"}}},
		Event{ID: "day", Kind: KindModelLaunched, Start: midnight, Precision: PrecisionDay, Subject: Subject{Models: []string{"b", "a"}}},
	); err != nil {
		t.Fatal(err)
	}
	index := service.Index(t.Context(), b1Query(t, url.Values{"q": {"claude"}}, true))
	if !slices.Equal(index.Providers, []string{"claude"}) || !slices.Equal(index.Models, []string{"a", "b"}) {
		t.Fatalf("filtered index names %v and %v, want every subject", index.Providers, index.Models)
	}
	if !slices.Equal(index.Marks.DateOnly, []bool{false}) {
		t.Fatalf("date_only=%v for one exact event at midnight", index.Marks.DateOnly)
	}
	if all := service.Index(t.Context(), Query{}); !slices.Equal(all.Marks.DateOnly, []bool{true, false}) {
		t.Fatalf("marks %v have date_only=%v", all.Marks.ID, all.Marks.DateOnly)
	}
}
