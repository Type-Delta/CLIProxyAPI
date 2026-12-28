package timeline

import (
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/MoeForge/moego/json"
	log "github.com/sirupsen/logrus"
)

type runState struct {
	Started      time.Time `json:"started_at"`
	LastSeen     time.Time `json:"last_seen_at"`
	Version      string    `json:"version"`
	ConfigHash   string    `json:"config_hash"`
	Stopped      time.Time `json:"stopped_at,omitzero"`
	StartEventID string    `json:"start_event_id,omitempty"`
}

func (s *Service) runPath() string {
	return filepath.Join(filepath.Dir(s.options.Path), "timeline-run.json")
}

func (s *Service) heartbeat(now time.Time) error {
	if s.run.Started.IsZero() {
		if err := s.startRun(now); err != nil {
			return err
		}
	}
	s.run.LastSeen = now
	s.run.ConfigHash = s.configHash
	return writeTimelineFile(s.runPath(), s.run)
}

func (s *Service) startRun(now time.Time) error {
	var previous runState
	data, err := os.ReadFile(s.runPath())
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return err
	case json.Unmarshal(data, &previous) != nil || previous.Started.IsZero() || previous.LastSeen.Before(previous.Started):
		log.Error("timeline heartbeat is corrupt")
		previous = runState{}
	}

	next := runState{Started: now, LastSeen: now, Version: s.options.Version, ConfigHash: s.configHash}
	var events []Event
	if !previous.Started.IsZero() {
		event := restartEvent(now, previous, s.options.Version)
		lastRunEnd := previous.Stopped
		if lastRunEnd.IsZero() {
			lastRunEnd = previous.LastSeen
		}
		if last, ok := s.journal.Get(previous.StartEventID); ok && last.End != nil &&
			lastRunEnd.Sub(previous.Started) < 2*time.Minute &&
			!now.Before(*last.End) && now.Sub(*last.End) < 10*time.Minute {
			last.End = &now
			if last.Stats == nil {
				last.Stats = map[string]float64{"restarts": 1}
			}
			last.Stats["restarts"]++
			if event.Severity == SeverityCritical || last.Severity != SeverityCritical && event.Kind == KindUpdated {
				last.Kind, last.Severity, last.Title, last.Details = event.Kind, event.Severity, event.Title, event.Details
			}
			if len(event.Changes) > 0 {
				if len(last.Changes) > 0 {
					event.Changes[0].Before = last.Changes[0].Before
				}
				last.Changes = event.Changes
			}
			event = last
		}
		next.StartEventID = event.ID
		events = append(events, event)
		if previous.ConfigHash != "" && s.configHash != "" && previous.ConfigHash != s.configHash {
			event := automatic(KindConfigChanged, now, "Configuration changed while CPA was stopped")
			event.Precision = PrecisionNoticed
			events = append(events, event)
		}
	}
	if s.coverage["lifecycle"].IsZero() {
		s.coverage["lifecycle"] = now
		s.coverage["config"] = now
		if err := s.journal.update(events, nil, false, "coverage", s.coverage); err != nil {
			delete(s.coverage, "lifecycle")
			delete(s.coverage, "config")
			return err
		}
	} else if err := s.journal.Put(events...); err != nil {
		return err
	}
	s.run = next
	return nil
}

func restartEvent(now time.Time, previous runState, version string) Event {
	event := automatic(KindRestarted, now, "CPA restarted")
	event.End = &now
	event.Stats = map[string]float64{"restarts": 1}
	stop := previous.Stopped
	if stop.IsZero() {
		stop = previous.LastSeen
		event.Kind, event.Severity, event.Title = KindUncleanStop, SeverityCritical, "CPA stopped unexpectedly"
		event.Details = "The exact stop time is unknown by up to a minute. The range begins at the last heartbeat."
	} else if previous.Version != version {
		event.Kind, event.Title = KindUpdated, "CPA updated"
	}
	if previous.Version != version {
		event.Changes = []Change{{Field: "version", Before: previous.Version, After: version}}
	}
	if stop.Before(now) {
		event.Start = stop.UTC()
	}
	return event
}

// Stop marks the last heartbeat as clean after the timeline loop exits.
func (s *Service) Stop() {
	s.drain()
	s.runMu.Lock()
	defer s.runMu.Unlock()
	if !s.Enabled() || s.run.Started.IsZero() || !s.run.Stopped.IsZero() {
		return
	}
	now := s.now()
	next := s.run
	next.Stopped, next.LastSeen, next.ConfigHash = now, now, s.configHash
	if err := writeTimelineFile(s.runPath(), next); err != nil {
		s.logError(err)
		return
	}
	s.run = next
}

func localCoverage(doc journalFile) []Coverage {
	var since map[string]time.Time
	_ = json.Unmarshal(doc.State["coverage"], &since)
	result := make([]Coverage, 0, 3)
	for _, name := range []string{"lifecycle", "config", "credentials"} {
		entry := Coverage{Source: name, Available: true}
		if value := since[name]; !value.IsZero() {
			entry.Since = &value
		}
		result = append(result, entry)
	}
	return result
}
