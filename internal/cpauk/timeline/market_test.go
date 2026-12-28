package timeline

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/backend"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
)

type sourceTestReleaseReader struct {
	fetch  func()
	models []backend.ModelRelease
	at     time.Time
}

func (r *sourceTestReleaseReader) ModelReleases() ([]backend.ModelRelease, time.Time) {
	return r.models, r.at
}

func (r *sourceTestReleaseReader) FetchModelReleases(context.Context) error {
	if r.fetch != nil {
		r.fetch()
	}
	return nil
}

func TestMarketDownloadsTheCatalogOnlyWhenItNeverReadOne(t *testing.T) {
	now := time.Date(2026, time.June, 1, 17, 0, 0, 0, time.UTC)
	fetches := 0
	reader := &sourceTestReleaseReader{fetch: func() { fetches++ }}
	journal := newSourceTestJournal()
	newRecorder := func() *MarketRecorder {
		recorder := NewMarketRecorder(journal, reader, func() time.Time { return now })
		recorder.catalog = func() ([]registry.StaticCatalogModel, bool) { return []registry.StaticCatalogModel{{ID: "m"}}, true }
		return recorder
	}
	recorder := newRecorder()
	for range 3 {
		if err := recorder.Run(t.Context()); !errors.Is(err, errCatalogPending) {
			t.Fatalf("run without a catalog: %v", err)
		}
	}
	if fetches != 1 {
		t.Fatalf("a failed download was repeated too soon: %d", fetches)
	}
	now = now.Add(time.Hour)
	reader.fetch = func() {
		fetches++
		reader.at = now
		reader.models = []backend.ModelRelease{{Vendor: "v", Model: "m", ReleaseDate: "2026-05-01"}}
	}
	if err := recorder.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	reader.at, reader.models = time.Time{}, nil
	_ = newRecorder().Run(t.Context())
	if fetches != 2 || len(journal.Select(func(e *Event) bool { return e.Kind == KindModelLaunched })) != 1 {
		t.Fatalf("fetches = %d, events = %+v", fetches, journal.events)
	}
}

func TestMarketLaunchCorrectionRetirementAndPrices(t *testing.T) {
	ctx := context.Background()
	first := time.Date(2026, time.June, 1, 17, 0, 0, 0, time.UTC)
	reader := &sourceTestReleaseReader{at: first, models: []backend.ModelRelease{
		{Vendor: "anthropic", Model: "claude-4-5-20260501", ReleaseDate: "2026-05-01", InputPerMillion: 5e9, OutputPerMillion: 25e9, HasTokenPrices: true},
		{Vendor: "anthropic", Model: "claude-other", ReleaseDate: "2026-05-01", Status: "deprecated"},
		{Vendor: "anthropic", Model: "claude-latest", ReleaseDate: "2026-05-01"},
		{Vendor: "anthropic", Model: "partial", ReleaseDate: "2026-05"},
		{Vendor: "anthropic", Model: "unknown", ReleaseDate: "2026-05-01"},
	}}
	journal := newSourceTestJournal()
	recorder := NewMarketRecorder(journal, reader, func() time.Time { return reader.at })
	recorder.catalog = func() ([]registry.StaticCatalogModel, bool) {
		return []registry.StaticCatalogModel{{ID: "anthropic/claude-4.5"}, {ID: "partial"}, {ID: "claude-other"}}, false
	}
	recorder.liveIDs = func() []string { return []string{"claude-other", "claude.other", "claude-latest"} }
	if err := recorder.Run(ctx); err != nil && !errors.Is(err, errCatalogPending) {
		t.Fatal(err)
	}
	launches := journal.Select(func(e *Event) bool { return e.Kind == KindModelLaunched })
	if len(journal.events) != 1 || len(launches) != 1 ||
		!slices.Equal(launches[0].Subject.Models, []string{"claude-4.5", "claude-other"}) ||
		launches[0].Precision != PrecisionDay || launches[0].Links[0] != modelsDevLink {
		t.Fatalf("expected one grouped launch and a silent baseline: %+v", journal.events)
	}

	reader.at = reader.at.Add(time.Hour)
	reader.models[0].ReleaseDate = "2026-05-02"
	reader.models[0].Status = "deprecated"
	reader.models[0].InputPerMillion = 4_123_000_000
	if err := recorder.Run(ctx); err != nil && !errors.Is(err, errCatalogPending) {
		t.Fatal(err)
	}
	launches = journal.Select(func(e *Event) bool { return e.Kind == KindModelLaunched })
	prices := journal.Select(func(e *Event) bool { return e.Kind == KindPriceChanged })
	retired := journal.Select(func(e *Event) bool { return e.Kind == KindModelRetired })
	if len(launches) != 2 || !slices.Equal(launches[0].Subject.Models, []string{"claude-other"}) ||
		!slices.Equal(launches[1].Subject.Models, []string{"claude-4.5"}) || launches[1].Start.Day() != 2 {
		t.Fatalf("correction did not split the launch group: %+v", launches)
	}
	if len(prices) != 1 || prices[0].Changes[0].Before != "$5.00 / $25.00" || prices[0].Changes[0].After != "$4.123 / $25.00" ||
		len(retired) != 1 || retired[0].Start != reader.at || retired[0].Precision != PrecisionNoticed {
		t.Fatalf("unexpected observation events: prices=%+v retirement=%+v", prices, retired)
	}
	correctedID := launches[1].ID
	reader.at = reader.at.Add(time.Hour)
	reader.models[0].ReleaseDate = "2026-05-03"
	if err := recorder.Run(ctx); err != nil && !errors.Is(err, errCatalogPending) {
		t.Fatal(err)
	}
	if err := recorder.Run(ctx); err != nil && !errors.Is(err, errCatalogPending) {
		t.Fatal(err)
	}
	if correction, ok := journal.Get(correctedID); !ok || correction.Start.Day() != 3 || len(journal.events) != 4 {
		t.Fatalf("correction should update the existing launch: %+v", journal.events)
	}
	coverage := recorder.Coverage(ctx)
	if !coverage[0].Available || *coverage[0].Since != first || coverage[1].Available {
		t.Fatalf("unexpected coverage: %+v", coverage)
	}
}

func TestCatalogTimelineReadinessAndDelayedRemoval(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, time.June, 1, 17, 0, 0, 0, time.UTC)
	alpha := registry.StaticCatalogModel{ID: "alpha", Vendor: "openai", Provider: "codex", ContextLength: 100}
	beta := registry.StaticCatalogModel{ID: "beta", Vendor: "openai", Provider: "codex"}
	gamma := registry.StaticCatalogModel{ID: "gamma", Vendor: "openai", Provider: "codex"}
	entry := []registry.StaticCatalogModel{alpha, beta}
	ready := false
	journal := newSourceTestJournal()
	recorder := NewMarketRecorder(journal, nil, func() time.Time { return now })
	recorder.catalog = func() ([]registry.StaticCatalogModel, bool) { return entry, ready }
	run := func() {
		t.Helper()
		if err := recorder.Run(ctx); err != nil && !errors.Is(err, errCatalogPending) {
			t.Fatal(err)
		}
	}
	run()
	entry = []registry.StaticCatalogModel{alpha, gamma}
	ready = true
	run()
	if len(journal.events) != 0 || !recorder.Coverage(ctx)[1].Available {
		t.Fatalf("first ready snapshot should be silent: %+v", journal.events)
	}
	alpha.ContextLength = 200
	entry = []registry.StaticCatalogModel{alpha, beta, {ID: "delta", Vendor: "openai", Provider: "codex"}}
	now = now.Add(time.Minute)
	run()
	add := journal.Select(func(e *Event) bool { return e.Kind == KindModelAdded })
	update := journal.Select(func(e *Event) bool { return e.Kind == KindModelUpdated })
	if len(add) != 1 || !slices.Equal(add[0].Subject.Models, []string{"beta", "delta"}) ||
		len(update) != 1 || len(update[0].Changes) != 1 || update[0].Changes[0].Before != "100" || update[0].Changes[0].After != "200" {
		t.Fatalf("wrong catalog changes: %+v", journal.events)
	}
	now = now.Add(6*time.Hour - time.Second)
	run()
	if len(journal.events) != 2 {
		t.Fatalf("removal recorded early: %+v", journal.events)
	}
	now = now.Add(time.Second)
	run()
	remove := journal.Select(func(e *Event) bool { return e.Kind == KindModelRemoved })
	if len(remove) != 1 || !slices.Equal(remove[0].Subject.Models, []string{"gamma"}) || remove[0].Start != now {
		t.Fatalf("missing delayed removal: %+v", journal.events)
	}
}
