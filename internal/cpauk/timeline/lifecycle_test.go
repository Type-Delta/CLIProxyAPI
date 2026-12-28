package timeline

import (
	"os"
	"testing"
	"time"
)

func TestTimelineLifecycleCleanUncleanAndCrashLoop(t *testing.T) {
	now := b1Now
	options := Options{Now: func() time.Time { return now }, Version: "1", ConfigHash: "one"}
	s := b1Service(t, options)
	options.Path = s.options.Path
	s.tick(t.Context())
	if index := s.Index(t.Context(), Query{}); index.Total != 0 || !index.Coverage[0].Since.Equal(now) {
		t.Fatalf("initial coverage=%+v, events=%d", index.Coverage, index.Total)
	}
	now = now.Add(10 * time.Minute)
	s.Stop()
	stopped := now

	now = now.Add(time.Minute)
	options.Version, options.ConfigHash = "2", "two"
	s = b1Service(t, options)
	s.tick(t.Context())
	events := s.Journal().Select(nil)
	if len(events) != 2 || events[0].Kind != KindUpdated || !events[0].Start.Equal(stopped) ||
		!events[0].End.Equal(now) || events[0].Changes[0] != (Change{Field: "version", Before: "1", After: "2"}) ||
		events[1].Kind != KindConfigChanged || events[1].Precision != PrecisionNoticed || len(events[1].Changes) != 0 {
		t.Fatalf("updated events=%+v", events)
	}
	now = now.Add(time.Minute)
	options.Version = "3"
	s = b1Service(t, options)
	s.tick(t.Context())
	events = s.Journal().Select(nil)
	if len(events) != 2 || events[0].Kind != KindUncleanStop || !events[0].End.Equal(now) ||
		events[0].Severity != SeverityCritical || events[0].Stats["restarts"] != 2 ||
		events[0].Changes[0] != (Change{Field: "version", Before: "1", After: "3"}) {
		t.Fatalf("coalesced restarts=%+v", events)
	}
	for range 3 {
		now = now.Add(time.Minute)
		s.tick(t.Context())
	}
	lastSeen := now
	now = now.Add(4 * time.Minute)
	s = b1Service(t, options)
	s.tick(t.Context())
	events = s.Journal().Select(nil)
	last := events[len(events)-1]
	if len(events) != 3 || last.Kind != KindUncleanStop || !last.Start.Equal(lastSeen) || !last.End.Equal(now) || last.Details == "" {
		t.Fatalf("unclean stop=%+v", last)
	}

	now = now.Add(10 * time.Minute)
	s.Stop()
	now = now.Add(time.Minute)
	s = b1Service(t, options)
	s.tick(t.Context())
	events = s.Journal().Select(nil)
	if last := events[len(events)-1]; last.Kind != KindRestarted || len(last.Changes) != 0 || last.Severity != SeverityInfo {
		t.Fatalf("ordinary clean restart=%+v", last)
	}
}

func TestTimelineDisabledWritesNeitherFile(t *testing.T) {
	s := b1Service(t, Options{Enabled: func() bool { return false }})
	s.tick(t.Context())
	s.RecordPanic("/example/:id")
	s.RecordConfigLoad(true)
	s.Stop()
	for _, path := range []string{s.options.Path, s.runPath()} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("disabled timeline unexpectedly touched %s, stat=%v", path, err)
		}
	}
}
