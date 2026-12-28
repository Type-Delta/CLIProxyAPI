package timeline

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func b1Service(t *testing.T, options Options) *Service {
	t.Helper()
	if options.Path == "" {
		options.Path = filepath.Join(t.TempDir(), "timeline.json")
	}
	service, err := New(options)
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func TestJournalPersistsIsolatedCopiesAndState(t *testing.T) {
	s := b1Service(t, Options{})
	event := automatic(KindError, time.Now().UTC(), "Error")
	event.Stats = map[string]float64{"count": 1}
	event.Subject.Providers = []string{"provider"}
	if err := s.Journal().Put(event); err != nil {
		t.Fatal(err)
	}
	if err := s.Journal().SaveState("checkpoint", []int{1, 2}); err != nil {
		t.Fatal(err)
	}
	event.Subject.Providers[0] = "changed"
	got, _ := s.Journal().Get(event.ID)
	got.Stats["count"]++
	s.Journal().Select(func(e *Event) bool {
		e.Subject.Providers[0] = "also changed"
		return true
	})
	got, _ = s.Journal().Get(event.ID)
	if got.Subject.Providers[0] != "provider" || got.Stats["count"] != 1 {
		t.Fatalf("caller changed stored record: %+v", got)
	}
	reloaded := b1Service(t, s.options)
	got, ok := reloaded.Journal().Get(event.ID)
	var checkpoint []int
	saved, err := reloaded.Journal().LoadState("checkpoint", &checkpoint)
	if !ok || got.Title != event.Title || !saved || err != nil || !slices.Equal(checkpoint, []int{1, 2}) {
		t.Fatalf("reopened record=%+v, state=%v, error=%v", got, checkpoint, err)
	}
	if err := reloaded.Journal().Remove(event.ID); err != nil {
		t.Fatal(err)
	}
	if _, ok := b1Service(t, s.options).Journal().Get(event.ID); ok {
		t.Fatal("removed event returned after reopening")
	}
}

func TestJournalQuarantinesCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "timeline.json")
	corrupt := []byte(`{"schema_version":1,"events":[`)
	if err := os.WriteFile(path, corrupt, 0o600); err != nil {
		t.Fatal(err)
	}
	s := b1Service(t, Options{Path: path})
	if len(s.Journal().Select(nil)) != 0 {
		t.Fatal("corrupt journal had events")
	}
	matches, err := filepath.Glob(path + ".corrupt-*")
	if err != nil || len(matches) != 1 {
		t.Fatalf("quarantine files: %v, %v", matches, err)
	}
	data, err := os.ReadFile(matches[0])
	if err != nil || !slices.Equal(data, corrupt) {
		t.Fatalf("corrupt original was lost: %s, %v", data, err)
	}
	if err := s.Journal().SaveState("ready", true); err != nil {
		t.Fatal(err)
	}
	var ready bool
	if ok, err := b1Service(t, s.options).Journal().LoadState("ready", &ready); !ok || err != nil || !ready {
		t.Fatalf("recovered state=%v, %v, %v", ready, ok, err)
	}
}

func TestJournalCapsAutomaticAndManualSeparately(t *testing.T) {
	s := b1Service(t, Options{})
	now := time.Now().UTC()
	events := make([]Event, maxAutomatic+1)
	for i := range events {
		events[i] = Event{ID: fmt.Sprint(i), Origin: OriginAutomatic, Start: now.Add(time.Duration(i) * time.Second)}
	}
	manual := make([]Event, maxManual)
	for i := range manual {
		manual[i] = Event{ID: fmt.Sprintf("manual-%d", i), Origin: OriginManual, Start: now.Add(-time.Hour)}
	}
	if err := s.journal.update(manual, nil, true, "", nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Journal().Put(events...); err != nil {
		t.Fatal(err)
	}
	if _, exists := s.Journal().Get("0"); exists {
		t.Fatal("oldest automatic event was retained")
	}
	kept := s.Journal().Select(nil)
	if len(kept) != maxManual+maxAutomatic || kept[0].Origin != OriginManual {
		t.Fatalf("retained %d events, first event %q", len(kept), kept[0].ID)
	}
	if err := s.journal.update([]Event{{ID: "excess", Origin: OriginManual}}, nil, true, "", nil); !errors.Is(err, ErrManualLimit) {
		t.Fatalf("manual cap returned %v", err)
	}
}
