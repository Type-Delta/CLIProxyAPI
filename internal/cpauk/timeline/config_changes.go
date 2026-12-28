package timeline

import (
	"slices"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"gopkg.in/yaml.v3"
)

// ConfigChanged queues a pair of immutable runtime configuration snapshots.
// The diff and disk I/O run on the timeline worker.
func (s *Service) ConfigChanged(oldYAML, nextYAML []byte, sourceHash string) {
	now := s.now()
	s.enqueue(func() {
		if sourceHash != "" {
			s.configHash = sourceHash
		}
		if !s.Enabled() || len(oldYAML) == 0 || len(nextYAML) == 0 {
			return
		}
		var old, next config.Config
		if yaml.Unmarshal(oldYAML, &old) != nil || yaml.Unmarshal(nextYAML, &next) != nil {
			return
		}
		s.logError(s.recordConfigChange(now, config.ChangedSettings(&old, &next)))
	})
}

func (s *Service) recordConfigChange(now time.Time, fields []string) error {
	if len(fields) == 0 {
		return nil
	}
	event := automatic(KindConfigChanged, now, "Configuration changed")
	event.Stats = map[string]float64{"saves": 1}
	doc, _ := s.journal.snapshot()
	for i := len(doc.Events) - 1; i >= 0; i-- {
		last := doc.Events[i]
		if last.Kind != KindConfigChanged || last.Origin != OriginAutomatic || last.Precision != PrecisionExact {
			continue
		}
		previous := last.UpdatedAt
		if previous.IsZero() {
			previous = last.Start
		}
		if !now.Before(previous) && now.Sub(previous) < 10*time.Minute {
			event = cloneEvent(last)
			event.UpdatedAt = now
			event.Stats["saves"]++
		}
		break
	}
	for _, field := range fields {
		if !slices.ContainsFunc(event.Changes, func(change Change) bool { return change.Field == field }) {
			event.Changes = append(event.Changes, Change{Field: field})
		}
	}
	slices.SortFunc(event.Changes, func(a, b Change) int { return strings.Compare(a.Field, b.Field) })
	if err := s.journal.Put(event); err != nil {
		return err
	}
	if !s.run.Started.IsZero() {
		s.run.ConfigHash = s.configHash
		return writeTimelineFile(s.runPath(), s.run)
	}
	return nil
}
