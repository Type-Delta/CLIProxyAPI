package benchmark

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/clickhouse"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/clickhouse/chtest"
)

func gzipLogTest(t *testing.T, payload []byte) *bytes.Reader {
	t.Helper()
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := writer.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return bytes.NewReader(compressed.Bytes())
}

func TestArchiveRejectsInvalidUploads(t *testing.T) {
	service, _, _ := newTestService(t, goodUsage)
	poll(t, service, "", nil, 0)
	if err := service.Start(nil); err != nil {
		t.Fatal(err)
	}
	work := poll(t, service, "", nil, 1)
	lease := work.Assignments[0].Lease
	for _, check := range []struct {
		body *bytes.Reader
		want error
	}{
		{gzipLogTest(t, []byte(`{"try_id":"unknown:0:1"}`)), ErrUnknownTry},
		{gzipLogTest(t, []byte(`{"try_id":"`+lease+`"}`)), ErrTryRunning},
		{bytes.NewReader(make([]byte, MaxCompressedLogs+1)), ErrLogTooLarge},
		{gzipLogTest(t, bytes.Repeat([]byte(" "), MaxLogPayload+1)), ErrLogTooLarge},
		{bytes.NewReader([]byte("not gzip")), ErrInvalid},
	} {
		if err := service.StoreRunnerLogs(t.Context(), check.body); !errors.Is(err, check.want) {
			t.Fatalf("StoreRunnerLogs = %v, want %v", err, check.want)
		}
	}
	if err := service.Report(Report{Lease: lease, Outcome: OutcomePass}); err != nil {
		t.Fatal(err)
	}
	for _, check := range []struct {
		payload string
		want    error
	}{
		{`,"files":[{"name":"suite"}]`, ErrInvalid},
		{`,"steps":[{"step":1,"call":0},{"step":1,"call":1}]`, ErrInvalid},
		{"", ErrNoLogStore},
	} {
		body := gzipLogTest(t, []byte(`{"try_id":"`+lease+`"`+check.payload+`}`))
		if err := service.StoreRunnerLogs(t.Context(), body); !errors.Is(err, check.want) {
			t.Fatalf("StoreRunnerLogs = %v, want %v", err, check.want)
		}
	}
}

func TestArchiveBackfillsAndRewritesSettledUsage(t *testing.T) {
	// The first process ran without a DSN. Only its JSON history is carried over.
	original, clock, path := newTestService(t, goodUsage)
	poll(t, original, "", nil, 0)
	if err := original.Start(nil); err != nil {
		t.Fatal(err)
	}
	old := poll(t, original, "", nil, 1)
	oldLease := old.Assignments[0].Lease
	if err := original.Report(Report{Lease: oldLease, Outcome: OutcomeInvalid, SessionID: "codex:previous"}); err != nil {
		t.Fatal(err)
	}
	clock.advance(settleDelay)
	original.settle(t.Context()) // Invalid tries are discarded and retried.
	original.mu.Lock()
	original.skipLocked(original.activeLocked(), func(Target) string { return ReasonNoCredential }, clock.now)
	original.mu.Unlock()
	if err := original.Cancel(old.SetID); err != nil {
		t.Fatal(err)
	}

	handle := chtest.Handle(t)
	service, err := New(Options{Path: path, Usage: goodUsage, Now: func() time.Time { return clock.now }, ClickHouse: handle})
	if err != nil {
		t.Fatal(err)
	}
	db, err := handle.Get(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	flush := func() {
		t.Helper()
		for {
			worked, errFlush := service.flushArchive(t.Context())
			if errFlush != nil {
				t.Fatal(errFlush)
			}
			if !worked {
				return
			}
		}
	}
	flush()
	type row struct {
		Session, State, Result string
		Requests               *int64
		Counted                bool
	}
	read := func(lease string) row {
		t.Helper()
		var got row
		errRead := db.Conn().QueryRow(t.Context(), "SELECT session_id, run_state, result, requests, counted FROM `"+db.Database()+"`.benchmark_tries FINAL WHERE try_id = ?", lease).
			Scan(&got.Session, &got.State, &got.Result, &got.Requests, &got.Counted)
		if errRead != nil {
			t.Fatal(errRead)
		}
		return got
	}
	if got := read(oldLease); got.Session != "codex:previous" || got.State != string(SetCancelled) || got.Counted || got.Requests == nil || *got.Requests != 3 {
		t.Fatalf("backfilled row = %+v", got)
	}
	// Skipped tasks have the public Logs ID in common, but each case survives FINAL.
	var skipped uint64
	if err = db.Conn().QueryRow(t.Context(), "SELECT count() FROM `"+db.Database()+"`.benchmark_tries FINAL WHERE set_id = ? AND result = 'skipped' AND NOT counted", old.SetID).Scan(&skipped); err != nil || skipped != 4 {
		t.Fatalf("backfilled skips = %d (%v)", skipped, err)
	}

	if err = service.Start(nil); err != nil {
		t.Fatal(err)
	}
	next := poll(t, service, "", nil, 1)
	lease := next.Assignments[0].Lease
	if _, err = service.Poll(t.Context(), PollRequest{SuiteRevision: "rev", Cases: []string{"a", "b"}, SetID: next.SetID,
		Running: []string{lease}, Resources: &ResourceSample{Host: ResourcePool{CPUPercent: 20, MemoryAvailableMB: 500},
			Tasks: []TaskSample{{Lease: lease, Phase: PhaseWorking, CPUPercent: 65, MemoryMB: 25, PeakMemoryMB: 30}}}}); err != nil {
		t.Fatal(err)
	}
	if err = service.Report(Report{Lease: lease, Outcome: OutcomePass, SessionID: "codex:new"}); err != nil {
		t.Fatal(err)
	}
	if err = service.spoolArchiveSamples(); err != nil {
		t.Fatal(err)
	}
	// Simulate a restart before delivery. The pending sample is still on disk.
	service, err = New(Options{Path: path, Usage: goodUsage, Now: func() time.Time { return clock.now }, ClickHouse: handle})
	if err != nil {
		t.Fatal(err)
	}
	flush()
	if got := read(lease); got.Result != "pass" || got.Requests != nil || got.Counted {
		t.Fatalf("unsettled row = %+v", got)
	}
	clock.advance(settleDelay)
	service.settle(context.Background())
	flush()
	if got := read(lease); got.State != string(SetRunning) || got.Requests == nil || *got.Requests != 3 || !got.Counted {
		t.Fatalf("settled row = %+v", got)
	}
	if err = service.Cancel(next.SetID); err != nil {
		t.Fatal(err)
	}
	flush()
	if got := read(lease); got.State != string(SetCancelled) || got.Session != "codex:new" || !got.Counted {
		t.Fatalf("ended row = %+v", got)
	}
	var count uint64
	var memory int64
	if err = db.Conn().QueryRow(t.Context(), "SELECT count(), sum(memory_mb) FROM `"+db.Database()+"`.benchmark_samples FINAL WHERE try_id = ?", lease).Scan(&count, &memory); err != nil || count != 1 || memory != 25 {
		t.Fatalf("passing try measurements = %d %d (%v)", count, memory, err)
	}
}

func TestArchiveRetainsPendingDataWhenClickHouseIsUnavailable(t *testing.T) {
	original, _, path := newTestService(t, goodUsage)
	poll(t, original, "", nil, 0)
	if err := original.Start(nil); err != nil {
		t.Fatal(err)
	}
	work := poll(t, original, "", nil, 1)
	lease := work.Assignments[0].Lease
	if err := original.Report(Report{Lease: lease, Outcome: OutcomePass}); err != nil {
		t.Fatal(err)
	}
	handle := clickhouse.NewHandle(clickhouse.Config{DSN: "clickhouse://localhost"})
	if err := handle.Close(); err != nil {
		t.Fatal(err)
	}
	service, err := New(Options{Path: path, ClickHouse: handle})
	if err != nil {
		t.Fatal(err)
	}
	service.archive.pending = []logSample{{SetID: work.SetID, At: service.options.Now().UTC(), Task: TaskSample{Lease: lease}}}
	if err = service.spoolArchiveSamples(); err != nil {
		t.Fatal(err)
	}
	if _, err = service.flushArchive(t.Context()); err == nil {
		t.Fatal("expected unavailable ClickHouse")
	}
	if service.archive.dirty[work.SetID] == nil {
		t.Fatal("try was dropped after failed delivery")
	}
	files, err := os.ReadDir(service.archive.dir)
	if err != nil || len(files) != 1 {
		t.Fatalf("spool files = %v (%v)", files, err)
	}
	data, err := os.ReadFile(filepath.Join(service.archive.dir, files[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	var samples []logSample
	if err = json.Unmarshal(data, &samples); err != nil || len(samples) != 1 || samples[0].Task.Lease != lease {
		t.Fatalf("pending samples = %v (%v)", samples, err)
	}
	if err = service.StoreRunnerLogs(t.Context(), gzipLogTest(t, []byte(`{"try_id":"`+lease+`"}`))); !errors.Is(err, ErrLogStore) || !strings.Contains(err.Error(), "handle closed") {
		t.Fatalf("upload error = %v", err)
	}
}
