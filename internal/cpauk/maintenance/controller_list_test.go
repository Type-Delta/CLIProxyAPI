package maintenance

import (
	"context"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/model"
)

func TestControllerListFiltersByKindAndPreservesParams(t *testing.T) {
	now := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	started := make(chan struct{})
	release := make(chan struct{})
	controller := New(Hooks{}, map[string]Operation{
		"reprice": func(ctx context.Context, _ map[string]any, _ ProgressFunc) (map[string]any, error) {
			close(started)
			<-release
			return map[string]any{"dry_run": true}, nil
		},
		"checkpoint": func(context.Context, map[string]any, ProgressFunc) (map[string]any, error) {
			return map[string]any{"checkpoint": "complete"}, nil
		},
	})
	controller.now = func() time.Time {
		current := now
		now = now.Add(time.Second)
		return current
	}

	first, err := controller.Start(context.Background(), Request{Kind: "checkpoint"})
	if err != nil {
		t.Fatalf("start checkpoint: %v", err)
	}
	if _, err := controller.Await(context.Background(), first.JobID); err != nil {
		t.Fatalf("await checkpoint: %v", err)
	}

	second, err := controller.Start(context.Background(), Request{
		Kind:    "reprice",
		Options: map[string]any{"online": true},
		Params:  map[string]any{"all_history": true, "dry_run": true, "time_zone": "UTC"},
	})
	if err != nil {
		t.Fatalf("start reprice: %v", err)
	}
	<-started

	repriceJobs := controller.List(context.Background(), "reprice")
	if len(repriceJobs) != 1 {
		t.Fatalf("len(List(reprice)) = %d, want 1", len(repriceJobs))
	}
	if repriceJobs[0].JobID != second.JobID || repriceJobs[0].State != model.JobRunning {
		t.Fatalf("reprice job = %+v", repriceJobs[0])
	}
	if repriceJobs[0].Params["all_history"] != true || repriceJobs[0].Params["dry_run"] != true {
		t.Fatalf("reprice job params = %+v", repriceJobs[0].Params)
	}

	allJobs := controller.List(context.Background(), "")
	if len(allJobs) != 2 || allJobs[0].JobID != second.JobID || allJobs[1].JobID != first.JobID {
		t.Fatalf("List(all) order = %+v", allJobs)
	}

	close(release)
	done, err := controller.Await(context.Background(), second.JobID)
	if err != nil {
		t.Fatalf("await reprice: %v", err)
	}
	if done.State != model.JobSucceeded || done.Params["dry_run"] != true {
		t.Fatalf("completed reprice = %+v", done)
	}
}
