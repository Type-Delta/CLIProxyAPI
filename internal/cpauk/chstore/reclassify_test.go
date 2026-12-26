package chstore

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/clickhouse/chtest"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/model"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/failureclass"
)

type reclassifyStored struct {
	At, Tokens, Cost int64
	Outcome, Payload string
	Class            *string
	Version          uint64
}

func reclassifyFixture(t *testing.T, n int, at time.Time, class, body string) model.Event {
	t.Helper()
	events := loadFixtureEvents(t)
	e := events[0]
	e.AttemptID = fmt.Sprintf("%032x", n+1)
	e.ProxyRequestID = e.AttemptID
	e.RequestedAt = at
	e.Succeeded = false
	e.Outcome = "failed"
	e.ErrorClass = &class
	e.UpstreamErrorBody = nil
	if body != "" {
		e.UpstreamErrorBody = &body
	}
	e.UpstreamStatusCode, e.ProxyStatusCode, e.ProxyError = nil, nil, nil
	e.UpstreamSentAt, e.RespondedAt, e.FailureHop, e.CancellationSource = nil, nil, nil, nil
	return e
}

func reclassifyRead(t *testing.T, s *Store, e model.Event) reclassifyStored {
	t.Helper()
	var current reclassifyStored
	err := s.db.Conn().QueryRow(context.Background(), `SELECT requested_at_ns,total_tokens,ifNull(known_cost_nano,0),
ifNull(outcome,''),event_json,error_class,version FROM `+s.table("analytics_events")+
		" FINAL WHERE requested_at_ns=? AND attempt_id=? AND is_deleted=0", e.RequestedAt.UnixNano(), e.AttemptID).
		Scan(&current.At, &current.Tokens, &current.Cost, &current.Outcome, &current.Payload, &current.Class, &current.Version)
	if err != nil {
		t.Fatal(err)
	}
	return current
}

func reclassifyAssertOnlyClass(t *testing.T, before, after reclassifyStored, want string) {
	t.Helper()
	if after.Class == nil || *after.Class != want || ojson.Get(after.Payload, "error_class").String() != want || after.Version <= before.Version {
		t.Fatalf("class=%v JSON class=%q version=%d, want %q after version=%d", after.Class,
			ojson.Get(after.Payload, "error_class").String(), after.Version, want, before.Version)
	}
	for _, row := range []*reclassifyStored{&before, &after} {
		doc := ojson.NewDocString(row.Payload)
		if err := doc.Set("error_class", nil); err != nil {
			t.Fatal(err)
		}
		row.Payload, row.Class, row.Version = doc.String(), nil, 0
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatal("reclassification changed stored data outside error_class and version")
	}
}

func TestReclassifyFailuresEvidenceAndNoOp(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)
	start := time.Date(2026, 9, 3, 0, 0, 0, 0, time.UTC)
	tests := []struct{ legacy, body, want string }{
		{"rate_limited", `{"error":{"code":"insufficient_quota"}}`, "provider.quota_exhausted"},
		{"upstream_unavailable", "stream disconnected before completion", "provider.overloaded"},
		{"upstream_rejected", "MissingSessionID", "cpa.upstream_request_invalid"},
		{"transport_failure", "connection reset by peer", "provider.connection"},
		{"auth_unavailable", "Claude OAuth safeguard", "client.safeguard_rejected"},
		{"upstream_rejected", "", "provider.timeout"},
		{"upstream_rejected", "", "client.context_length"},
	}
	var events []model.Event
	for i, tc := range tests {
		e := reclassifyFixture(t, i, start, tc.legacy, tc.body)
		if i == 5 {
			status := 504
			e.UpstreamStatusCode = &status
		}
		events = append(events, e)
	}
	for _, tc := range tests[:5] {
		events = append(events, reclassifyFixture(t, len(events), start, tc.legacy, ""))
	}
	success := reclassifyFixture(t, len(events), start, "upstream_rejected", "")
	success.Outcome, success.Succeeded = "succeeded", true
	canceled := reclassifyFixture(t, len(events)+1, start, "rate_limited", "")
	canceled.Outcome, canceled.Succeeded = "canceled", true
	historicalCancel := reclassifyFixture(t, len(events)+2, start, "transport_failure", `Post "https://example.com": context canceled`)
	historicalCancel.Outcome = ""

	// The earliest patch for this attempt wins over later patches and patches
	// that cover other retry attempts of the same request.
	target := events[6]
	success.ProxyRequestID = target.ProxyRequestID
	if err := s.WriteBatch(ctx, append(append([]model.Event{}, events...), success, canceled, historicalCancel)); err != nil {
		t.Fatal(err)
	}
	batch, err := s.db.Conn().PrepareBatch(synchronousWriteContext(ctx), "INSERT INTO "+s.table("analytics_outcomes")+
		" (proxy_request_id,attempt_ids,status_code,error,responded_at_ns,sequence)")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = batch.Abort() }()
	for _, patch := range []struct {
		id      string
		message string
	}{
		{success.AttemptID, "Individual quota reached"},
		{target.AttemptID, "maximum context length"},
		{target.AttemptID, "Individual quota reached"},
	} {
		if err := batch.Append(target.ProxyRequestID, []string{patch.id}, int64(400), patch.message, start.Add(time.Second).UnixNano(), s.nextVersion()); err != nil {
			t.Fatal(err)
		}
	}
	if err = batch.Send(); err != nil {
		t.Fatal(err)
	}
	all := append(append([]model.Event{}, events...), success, canceled, historicalCancel)
	before := make([]reclassifyStored, len(all))
	for i, event := range all {
		before[i] = reclassifyRead(t, s, event)
	}
	totals := c4bVisible(t, s)
	if totals.Attempts != int64(len(all)) || totals.Tokens == 0 {
		t.Fatalf("fixture totals=%+v", totals)
	}
	if err := s.reclassifyFailures(ctx, 3); err != nil {
		t.Fatal(err)
	}
	for i, event := range all {
		after := reclassifyRead(t, s, event)
		switch {
		case i < len(tests):
			reclassifyAssertOnlyClass(t, before[i], after, tests[i].want)
		case i < len(events):
			reclassifyAssertOnlyClass(t, before[i], after, failureclass.Normalize(*event.ErrorClass))
		default:
			if !reflect.DeepEqual(before[i], after) {
				t.Fatalf("nonfailure %d was replaced", i)
			}
		}
		before[i] = after
	}
	if got := c4bVisible(t, s); got != totals {
		t.Fatalf("before=%+v after=%+v", totals, got)
	}
	job, found, err := s.db.Job(ctx, reclassifyJob)
	if err != nil || !found || job.State != "done" {
		t.Fatalf("job=%+v found=%v err=%v", job, found, err)
	}
	if err = s.ReclassifyFailures(ctx); err != nil {
		t.Fatal(err)
	}
	again, _, err := s.db.Job(ctx, reclassifyJob)
	if err != nil || !reflect.DeepEqual(job, again) {
		t.Fatalf("completed job was rewritten: %+v -> %+v (%v)", job, again, err)
	}
	for i, event := range all {
		if after := reclassifyRead(t, s, event); !reflect.DeepEqual(before[i], after) {
			t.Fatalf("second run changed event %d", i)
		}
	}
}

func TestReclassifyFailuresResumesAfterWriteAndCancellation(t *testing.T) {
	ctx := context.Background()
	handle := chtest.Handle(t)
	cfg := Config{Path: filepath.Join(t.TempDir(), "legacy.db"), MaxStorageBytes: 64 << 20, PriceBook: fixturePriceBook()}
	s, err := Open(ctx, handle, cfg)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 9, 3, 0, 0, 0, 0, time.UTC)
	events := []model.Event{
		reclassifyFixture(t, 0, start, "transport_failure", "connection reset by peer"),
		reclassifyFixture(t, 1, start, "transport_failure", "connection reset by peer"),
		reclassifyFixture(t, 2, start, "transport_failure", "connection reset by peer"),
	}
	if err = s.WriteBatch(ctx, events); err != nil {
		t.Fatal(err)
	}
	if err = s.ReclassifyFailures(ctx); err == nil || !strings.Contains(err.Error(), "legacy import") {
		t.Fatalf("job ran before legacy import: %v", err)
	}
	if err = RunLegacyImport(ctx, s, cfg.Path); err != nil {
		t.Fatal(err)
	}
	interrupted := errors.New("interrupted after second insert")
	batches := 0
	crash := context.WithValue(ctx, c4bStepKey{}, func(step string) error {
		if step == "reclassify:raw" {
			batches++
			if batches == 2 {
				return interrupted
			}
		}
		return nil
	})
	if err = s.reclassifyFailures(crash, 1); !errors.Is(err, interrupted) {
		t.Fatalf("interruption=%v", err)
	}
	job, _, err := s.db.Job(ctx, reclassifyJob)
	if err != nil || job.State != "failed" || !strings.Contains(job.Detail, events[0].AttemptID) {
		t.Fatalf("job=%+v err=%v", job, err)
	}
	first := reclassifyRead(t, s, events[0])
	second := reclassifyRead(t, s, events[1])
	if err = s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	s, err = Open(ctx, handle, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close(ctx) }()
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	run = context.WithValue(run, c4bStepKey{}, func(step string) error {
		if step == "reclassify:checkpoint" {
			cancel()
		}
		return nil
	})
	if err = s.reclassifyFailures(run, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation=%v", err)
	}
	third := reclassifyRead(t, s, events[2])
	if third.Class == nil || *third.Class != "transport_failure" {
		t.Fatal("canceled run moved past the replayed batch")
	}
	if err = s.ReclassifyFailures(ctx); err != nil {
		t.Fatal(err)
	}
	for i, want := range []reclassifyStored{first, second} {
		if got := reclassifyRead(t, s, events[i]); !reflect.DeepEqual(got, want) {
			t.Fatalf("replay rewrote event %d", i)
		}
	}
	reclassifyAssertOnlyClass(t, third, reclassifyRead(t, s, events[2]), "provider.connection")
}

func TestReclassifyFailuresConcurrentIntake(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := openTestStore(t)
	start := time.Date(2026, 9, 3, 0, 0, 0, 0, time.UTC)
	first := reclassifyFixture(t, 0, start, "upstream_unavailable", "")
	last := reclassifyFixture(t, 1, start.Add(time.Minute), "upstream_unavailable", "")
	if err := s.WriteBatch(ctx, []model.Event{first, last}); err != nil {
		t.Fatal(err)
	}
	paused, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	run := context.WithValue(ctx, c4bStepKey{}, func(step string) error {
		if step == "reclassify:checkpoint" {
			select {
			case <-paused:
			default:
				close(paused)
				select {
				case <-ctx.Done():
				case <-release:
				}
			}
		}
		return nil
	})
	done := make(chan error, 1)
	go func() { done <- s.reclassifyFailures(run, 1) }()
	select {
	case <-paused:
	case err := <-done:
		t.Fatalf("job ended before first checkpoint: %v", err)
	}
	earlier := reclassifyFixture(t, 2, start.Add(-time.Second), "provider.overloaded", "insufficient_quota")
	later := reclassifyFixture(t, 3, start.Add(time.Second), "provider.overloaded", "insufficient_quota")
	replay := first
	replay.ErrorClass = later.ErrorClass
	if err := s.WriteBatch(ctx, []model.Event{earlier, later, replay}); err != nil {
		t.Fatal(err)
	}
	earlyBefore, lateBefore := reclassifyRead(t, s, earlier), reclassifyRead(t, s, later)
	release <- struct{}{}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if early, late := reclassifyRead(t, s, earlier), reclassifyRead(t, s, later); !reflect.DeepEqual(early, earlyBefore) || !reflect.DeepEqual(late, lateBefore) {
		t.Fatal("job changed concurrently ingested rows")
	}
	for _, event := range []model.Event{first, last} {
		if got := reclassifyRead(t, s, event); got.Class == nil || *got.Class != "provider.unavailable" {
			t.Fatal("historical row was missed or replaced by replay")
		}
	}
}

func TestReclassifyFailuresRefreshesRawBackedRollups(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)
	start := time.Date(2026, 9, 3, 0, 0, 0, 0, time.UTC)
	expired := reclassifyFixture(t, 0, start, "rate_limited", "insufficient_quota")
	first := reclassifyFixture(t, 1, start.Add(time.Hour), "rate_limited", `{"error":{"code":"insufficient_quota"}}`)
	second := reclassifyFixture(t, 2, first.RequestedAt.Add(time.Second), "rate_limited", `{"error":{"code":"server_is_overloaded"}}`)
	second.ProxyRequestID = first.ProxyRequestID
	if err := s.WriteBatch(ctx, []model.Event{expired, first, second}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ApplyRetention(ctx, start.Add(time.Hour), 1); err != nil {
		t.Fatal(err)
	}
	interrupted := errors.New("retention interrupted after publishing")
	run := context.WithValue(ctx, c4bStepKey{}, func(step string) error {
		if step == "raw:published" {
			return interrupted
		}
		return nil
	})
	if _, err := s.ApplyRetention(run, start.Add(2*time.Hour), 1); !errors.Is(err, interrupted) {
		t.Fatalf("retention interruption=%v", err)
	}
	totals := c4bVisible(t, s)
	if totals.Attempts != 3 || totals.Requests != 2 || totals.Tokens == 0 || totals.Money == 0 {
		t.Fatalf("fixture totals=%+v", totals)
	}
	table := s.table("analytics_rollups")
	readClasses := func(table string, at time.Time) []string {
		t.Helper()
		var classes []string
		query := "SELECT arraySort(groupUniqArray(error_class)) FROM " + table + " FINAL WHERE bucket_start_ns=? AND is_deleted=0 AND " + s.c4bPublishedPredicate()
		if err := s.db.Conn().QueryRow(ctx, query, at.UnixNano()).Scan(&classes); err != nil {
			t.Fatal(err)
		}
		return classes
	}
	if got := readClasses(table, first.RequestedAt); !reflect.DeepEqual(got, []string{"rate_limited"}) {
		t.Fatalf("starting rollup=%v", got)
	}
	run = context.WithValue(ctx, c4bStepKey{}, func(step string) error {
		if step == "reclassify:rollups-staged" {
			return interrupted
		}
		return nil
	})
	if err := s.reclassifyFailures(run, 1); !errors.Is(err, interrupted) {
		t.Fatalf("rollup staging interruption=%v", err)
	}
	if got := readClasses(table, first.RequestedAt); !reflect.DeepEqual(got, []string{"rate_limited"}) {
		t.Fatalf("unacknowledged rollup was visible: %v", got)
	}
	alreadyChanged := reclassifyRead(t, s, first)
	if err := s.reclassifyFailures(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if got := reclassifyRead(t, s, first); !reflect.DeepEqual(got, alreadyChanged) {
		t.Fatal("rollup recovery rewrote the already reclassified attempt")
	}
	for _, table := range []string{table, s.table("analytics_request_rollups")} {
		if got := readClasses(table, first.RequestedAt); !reflect.DeepEqual(got, []string{"provider.overloaded", "provider.quota_exhausted"}) {
			t.Fatalf("reclassified %s=%v", table, got)
		}
		if got := readClasses(table, start); !reflect.DeepEqual(got, []string{"rate_limited"}) {
			t.Fatalf("rollup-only bucket changed in %s: %v", table, got)
		}
	}
	if got := c4bVisible(t, s); got != totals {
		t.Fatalf("totals changed: %+v -> %+v", totals, got)
	}
}

func TestReclassifyKeepsCurrentClassWithReducedEvidence(t *testing.T) {
	event := reclassifyEvent{class: "cached.overloaded"}
	event.input.Status = 503
	event.input.ExecutorType = "auth-selection"
	if got := event.classify(); got != "cached.overloaded" {
		t.Fatalf("class = %q, want the class assigned at intake", got)
	}
	event.class = "auth_unavailable"
	if got := event.classify(); got == "auth_unavailable" {
		t.Fatal("legacy class was not upgraded")
	}
}
