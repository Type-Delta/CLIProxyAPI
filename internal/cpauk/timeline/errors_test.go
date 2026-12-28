package timeline

import (
	"testing"
	"time"
)

func TestTimelineErrorRangesAndPanicCounts(t *testing.T) {
	now := b1Now
	available := false
	s := b1Service(t, Options{Now: func() time.Time { return now }, StorageAvailable: func() bool { return available }})
	s.tick(t.Context())
	s.RecordPanic("/requests/:id")
	s.RecordPanic("/requests/:id")
	s.RecordPanic("/other/:id")
	if len(s.pending) != 2 {
		t.Fatalf("%d writes queued for panics on two routes", len(s.pending))
	}
	s.RecordConfigLoad(true)
	s.drain()
	now = now.Add(time.Minute)
	s.tick(t.Context())
	if events := s.Journal().Select(nil); len(events) != 3 {
		t.Fatalf("storage outage recorded before threshold: %+v", events)
	}
	now = now.Add(time.Minute)
	s.tick(t.Context())
	s.RecordConfigLoad(false)
	s.drain()
	now = now.Add(time.Minute)
	available = true
	s.tick(t.Context())
	now = b1Now.Add(time.Hour)
	s.RecordPanic("/requests/:id")
	s.drain()
	events := s.Journal().Select(nil)
	if len(events) != 5 {
		t.Fatalf("error events=%+v", events)
	}
	for _, event := range events {
		switch {
		case event.Title == "Analytics storage unavailable":
			if event.Ongoing || !event.Start.Equal(b1Now) || !event.End.Equal(b1Now.Add(3*time.Minute)) {
				t.Fatalf("storage outage=%+v", event)
			}
		case event.Title == "Configuration failed to load":
			if event.Ongoing || !event.End.Equal(b1Now.Add(2*time.Minute)) {
				t.Fatalf("config error=%+v", event)
			}
		case event.Start.Equal(b1Now) && event.Details == "/requests/:id":
			if event.Stats["count"] != 2 {
				t.Fatalf("panic count=%v", event.Stats)
			}
		}
	}
}
