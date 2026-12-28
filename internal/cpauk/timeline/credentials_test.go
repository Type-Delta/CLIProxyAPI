package timeline

import (
	"testing"
	"time"
)

func TestCredentialTimelineDebouncesAndGroupsChanges(t *testing.T) {
	now := b1Now
	list := []Credential{{Key: "a", ID: "old-id", Label: "old-label", Provider: "codex"}}
	options := Options{
		Now:               func() time.Time { return now },
		Credentials:       func() []Credential { return list },
		StoreCredentialID: func() bool { return false },
	}
	s := b1Service(t, options)
	options.Path = s.options.Path
	tick := func(minutes int) {
		now = now.Add(time.Duration(minutes) * time.Minute)
		s.tick(t.Context())
	}
	creds := func() []Event {
		return s.Journal().Select(func(event *Event) bool {
			switch event.Kind {
			case KindCredentialAdded, KindCredentialRemoved, KindCredentialEnabled, KindCredentialDisabled:
				return true
			default:
				return false
			}
		})
	}
	tick(0)
	tick(1)
	if found, err := s.Journal().LoadState("credentials", &map[string]Credential{}); found || err != nil {
		t.Fatalf("established baseline too early: %v %v", found, err)
	}
	tick(1)
	if len(creds()) != 0 {
		t.Fatal("baseline emitted a credential event")
	}

	// Restart with one old credential absent and two new ones visible.
	now = now.Add(10 * time.Minute)
	s = b1Service(t, options)
	list = nil
	tick(0)
	tick(1)
	list = []Credential{
		{Key: "b", ID: "new-id-b", Label: "new-label-b", Provider: "codex"},
		{Key: "c", ID: "new-id-c", Label: "new-label-c", Provider: "codex"},
	}
	tick(1)
	if len(creds()) != 0 {
		t.Fatal("first observation emitted a credential event")
	}
	tick(1)
	events := creds()
	if len(events) != 1 || events[0].Kind != KindCredentialAdded ||
		events[0].Precision != PrecisionNoticed || events[0].Stats["count"] != 2 {
		t.Fatalf("grouped additions: %+v", events)
	}
	for _, event := range events {
		if event.Subject.CredentialID != "" || event.Subject.CredentialLabel != "" {
			t.Fatalf("credential identity leaked: %+v", event.Subject)
		}
	}
	tick(1)
	if len(creds()) != 1 {
		t.Fatal("credential removal emitted after only two minutes")
	}
	tick(1)
	events = creds()
	if len(events) != 2 || events[1].Kind != KindCredentialRemoved || events[1].Precision != PrecisionNoticed {
		t.Fatalf("debounced removal: %+v", events)
	}
	list[0].Disabled = true
	tick(1)
	list[0].Disabled = false
	tick(1)
	events = creds()
	if len(events) != 4 || events[2].Kind != KindCredentialDisabled ||
		events[3].Kind != KindCredentialEnabled || events[3].Precision != PrecisionExact {
		t.Fatalf("credential enabled/disabled: %+v", events)
	}
}
