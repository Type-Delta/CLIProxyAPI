package benchmark

import (
	"context"
	"testing"
	"time"
)

func TestRestartKeepsTheKeyOfRunningTasks(t *testing.T) {
	service, clock, path := newTestService(t, goodUsage)
	poll(t, service, "", nil, 0)
	if err := service.Start(nil); err != nil {
		t.Fatal(err)
	}
	first := poll(t, service, "", nil, 2)
	// Heartbeats alone are not saved, so the file still holds the first one's time.
	for range 20 {
		clock.advance(time.Minute)
		poll(t, service, first.SetID, leases(first), 0)
	}
	restarted, err := New(Options{Path: path, Now: service.options.Now})
	if err != nil {
		t.Fatal(err)
	}
	restarted.advance()
	if !restarted.KeyValid(first.Key) {
		t.Fatal("a restart must not disable the key of running tasks")
	}
	clock.advance(runnerLostAfter + time.Second)
	restarted.advance()
	if restarted.KeyValid(first.Key) {
		t.Fatal("a runner that never returns must lose the key")
	}
}

func TestTimeoutDuringARestartIsRepeated(t *testing.T) {
	for _, restart := range []bool{false, true} {
		service, clock, path := newTestService(t, goodUsage)
		poll(t, service, "", nil, 0)
		if err := service.Start(nil); err != nil {
			t.Fatal(err)
		}
		first := poll(t, service, "", nil, 1)
		if restart {
			var err error
			if service, err = New(Options{Path: path, Usage: goodUsage, Now: service.options.Now}); err != nil {
				t.Fatal(err)
			}
		}
		if err := service.Report(Report{Lease: leases(first)[0], Outcome: OutcomeInvalid, Reason: ReasonTimeout}); err != nil {
			t.Fatal(err)
		}
		clock.advance(settleDelay)
		service.settle(context.Background())
		if repeated := service.doc.Sets[0].Attempts[0].State == AttemptPending; repeated != restart {
			t.Errorf("restart %v: repeated %v", restart, repeated)
		}
	}
}
