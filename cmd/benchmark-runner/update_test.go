package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
)

// newTestUpdater runs version "1" from a script and serves version "2" from another one.
func newTestUpdater(t *testing.T, next string) (*updater, benchmark.UpdateOrder) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the test programs are shell scripts")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/releases/benchmark-runner-2/benchmark-runner_"+runtime.GOOS+"_"+runtime.GOARCH {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(next))
	}))
	version, address := runnerVersion, releaseURL
	runnerVersion, releaseURL = "1", server.URL+"/releases/"
	t.Cleanup(func() { runnerVersion, releaseURL = version, address; server.Close() })
	work := t.TempDir()
	updates, err := newUpdater(work, nil)
	if err != nil {
		t.Fatal(err)
	}
	updates.wait, updates.executable = 0, filepath.Join(work, "runner")
	if err = os.WriteFile(updates.executable, []byte("old"), 0o755); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(next))
	return updates, benchmark.UpdateOrder{Version: "2", SHA256: hex.EncodeToString(sum[:]), Attempt: 4}
}

func content(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestUpdateSwitchesAndRollsBack(t *testing.T) {
	const next = "#!/bin/sh\necho 2\n"
	updates, order := newTestUpdater(t, next)
	updates.prepare(context.Background(), order)
	if report := updates.status(); report.State != benchmark.UpdateReady || report.Attempt != 4 {
		t.Fatalf("report = %+v", report)
	}
	restarts := 0
	updates.restart = func() error { restarts++; return nil }
	order.Install = true
	updates.follow(context.Background(), &order, false)
	if restarts != 0 || content(t, updates.executable) != "old" {
		t.Fatal("the runner switched while a task was running")
	}
	updates.follow(context.Background(), &order, true)
	if restarts != 1 || content(t, updates.executable) != next || content(t, updates.previous()) != "old" {
		t.Fatalf("restarts = %d, runner = %q", restarts, content(t, updates.executable))
	}

	// The new version starts on trial.
	runnerVersion = "2"
	if err := updates.load(); err != nil || updates.trial == nil || updates.startedTooOften() {
		t.Fatalf("trial = %+v, %v", updates.trial, err)
	}
	updates.rollBack(errors.New("no answer"))
	if restarts != 2 || content(t, updates.executable) != "old" {
		t.Fatalf("restarts = %d, runner = %q", restarts, content(t, updates.executable))
	}

	// The old version reports the failure after its restart, until CPA orders a retry.
	runnerVersion = "1"
	if err := updates.load(); err != nil || updates.trial != nil {
		t.Fatalf("trial = %+v, %v", updates.trial, err)
	}
	if report := updates.status(); report.State != benchmark.UpdateFailed || report.Version != "2" || report.Attempt != 4 || !strings.Contains(report.Error, "no answer") {
		t.Fatalf("report = %+v", report)
	}

	// A confirmed version is no longer on trial.
	runnerVersion = "2"
	if err := writeJSON(updates.path("trial.json"), trial{Version: "2", Starts: trialStarts}); err != nil {
		t.Fatal(err)
	}
	if err := updates.load(); err != nil || !updates.startedTooOften() {
		t.Fatalf("a version that keeps stopping must be noticed: %+v %v", updates.trial, err)
	}
	updates.confirm()
	if err := updates.load(); err != nil || updates.trial != nil {
		t.Fatalf("trial = %+v, %v", updates.trial, err)
	}
	updates.rollBack(errors.New("later error"))
	if restarts != 2 {
		t.Fatal("a confirmed version must not be rolled back")
	}
}

func TestBadUpdatesAreRejectedBeforeTheSwitch(t *testing.T) {
	tests := []struct {
		name, next, want string
		change           func(*benchmark.UpdateOrder)
	}{
		{"other version", "#!/bin/sh\necho 3\n", "calls itself", nil},
		{"does not start", "#!/bin/sh\nexit 1\n", "does not start", nil},
		{"checksum", "#!/bin/sh\necho 2\n", "checksum", func(order *benchmark.UpdateOrder) { order.SHA256 = strings.Repeat("0", 64) }},
		{"missing", "", "HTTP 404", func(order *benchmark.UpdateOrder) { order.Version = "9" }},
		{"path in version", "", "invalid version", func(order *benchmark.UpdateOrder) { order.Version = "../2" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			updates, order := newTestUpdater(t, test.next)
			if test.change != nil {
				test.change(&order)
			}
			updates.prepare(context.Background(), order)
			if report := updates.status(); report.State != benchmark.UpdateFailed || !strings.Contains(report.Error, test.want) {
				t.Fatalf("report = %+v, want %q", report, test.want)
			}
			order.Install = true
			updates.follow(context.Background(), &order, true)
			if content(t, updates.executable) != "old" {
				t.Fatal("a rejected version was installed")
			}
		})
	}
}

func TestDevelopmentBuildsNeverUpdate(t *testing.T) {
	updates, err := newUpdater(t.TempDir(), nil)
	if err != nil || updates != nil || updates.status() != nil {
		t.Fatalf("updates = %+v, %v", updates, err)
	}
	updates.follow(context.Background(), &benchmark.UpdateOrder{Version: "2", Install: true}, true)
	updates.confirm()
	updates.rollBack(errors.New("ignored"))
}
