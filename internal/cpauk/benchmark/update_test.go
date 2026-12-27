package benchmark

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRunnerUpdatesOnlyBetweenRuns(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)}
	options := Options{Path: filepath.Join(t.TempDir(), "benchmarks.json"), Usage: goodUsage, Now: func() time.Time { return clock.now },
		RunnerRelease: "2 linux/amd64=" + strings.Repeat("a", 64)}
	service, err := New(options)
	if err != nil {
		t.Fatal(err)
	}
	if err = service.UpdateSettings(testSettings()); err != nil {
		t.Fatal(err)
	}
	ask := func(version string, report *UpdateReport, running ...string) *UpdateOrder {
		t.Helper()
		if report != nil && report.Platform == "" {
			report.Platform = "linux/amd64"
		}
		set := ""
		if active := service.activeLocked(); active != nil {
			set = active.ID
		}
		response, err := service.Poll(context.Background(), PollRequest{Host: "box", Version: version, SuiteRevision: "rev", Cases: []string{"a", "b"},
			SetID: set, Running: running, FreeSlots: 1, Update: report})
		if err != nil {
			t.Fatal(err)
		}
		return response.Update
	}
	state := func() string {
		if update := service.Status().Runner.Update; update != nil {
			return update.State
		}
		return ""
	}

	if order := ask("1", nil); order != nil || state() != "" || service.Status().Runner.SelfUpdates {
		t.Fatalf("a runner that cannot update itself got %+v", order)
	}
	if err = service.Start(nil); err != nil {
		t.Fatal(err)
	}
	order := ask("1", &UpdateReport{})
	if order == nil || order.Version != "2" || order.SHA256 != strings.Repeat("a", 64) || order.Install || state() != UpdateDownloading {
		t.Fatalf("a run must not keep the runner from preparing: %+v %s", order, state())
	}
	running := service.activeLocked().Attempts[0].lease(service.activeLocked().ID)
	ready := &UpdateReport{Version: "2", Attempt: order.Attempt, State: UpdateReady}
	if order = ask("1", ready, running); order == nil || order.Install || state() != UpdateReady {
		t.Fatalf("the switch must wait for the run: %+v %s", order, state())
	}
	if err = service.Cancel(""); err != nil {
		t.Fatal(err)
	}
	if order = ask("1", ready, running); order.Install {
		t.Fatal("the switch must wait until the runner stopped its tasks")
	}
	if order = ask("1", ready); !order.Install || state() != UpdateInstalling {
		t.Fatalf("an idle runner must switch: %+v %s", order, state())
	}
	if err = service.Start(nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("a run started while the runner was being replaced: %v", err)
	}
	service.doc.NextRunAt = clock.now
	service.advance()
	if service.activeLocked() != nil {
		t.Fatal("a scheduled run started while the runner was being replaced")
	}
	if order = ask("2", &UpdateReport{}); order != nil || state() != "" {
		t.Fatalf("the update is done: %+v %s", order, state())
	}
	if last := service.live.events[len(service.live.events)-1]; last.Kind != EventRunnerUpdated {
		t.Fatalf("last event = %+v", last)
	}
	service.advance()
	if service.activeLocked() == nil {
		t.Fatal("the scheduled run must start once the runner is back")
	}
}

func TestFailedRunnerUpdateWaitsForRetry(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)}
	service, err := New(Options{Usage: goodUsage, Now: func() time.Time { return clock.now }, RunnerRelease: "2 linux/amd64=" + strings.Repeat("a", 64)})
	if err != nil {
		t.Fatal(err)
	}
	ask := func(report UpdateReport) *UpdateOrder {
		t.Helper()
		if report.Platform == "" {
			report.Platform = "linux/amd64"
		}
		response, err := service.Poll(context.Background(), PollRequest{Version: "1", SuiteRevision: "rev", Cases: []string{"a"}, Update: &report})
		if err != nil {
			t.Fatal(err)
		}
		return response.Update
	}
	failed := func(reason string) {
		t.Helper()
		update := service.Status().Runner.Update
		if update == nil || update.State != UpdateFailed || !strings.Contains(update.Error, reason) {
			t.Fatalf("update = %+v, want a failure with %q", update, reason)
		}
	}
	first := ask(UpdateReport{})
	broken := UpdateReport{Version: "2", Attempt: first.Attempt, State: UpdateFailed, Error: "HTTP 404"}
	if order := ask(broken); order != nil {
		t.Fatalf("a failed update was ordered again: %+v", order)
	}
	failed("HTTP 404")
	if err = service.RetryUpdate(); err != nil {
		t.Fatal(err)
	}
	second := ask(broken)
	if second == nil || second.Attempt == first.Attempt {
		t.Fatalf("the old failure must not end the retry: %+v", second)
	}
	ask(UpdateReport{Version: "2", Attempt: second.Attempt, State: UpdateReady})
	clock.advance(updateTimeout + time.Second)
	service.advance()
	failed("did not come back")
	if err = service.RetryUpdate(); err != nil {
		t.Fatal(err)
	}
	if order := ask(UpdateReport{Platform: "plan9/arm"}); order != nil {
		t.Fatalf("order = %+v", order)
	}
	failed("no runner build for plan9/arm")
	if err = service.RetryUpdate(); err != nil {
		t.Fatal(err)
	}
	if err = service.RetryUpdate(); !errors.Is(err, ErrConflict) {
		t.Fatalf("nothing was left to retry: %v", err)
	}
	for _, text := range []string{"2", "2 linux/amd64=abc", "../2 linux/amd64=" + strings.Repeat("a", 64)} {
		if got := parseRelease(text); got.version != "" {
			t.Errorf("parseRelease(%q) = %+v", text, got)
		}
	}
}
