package timeline

import "time"

// RecordPanic counts panics of a route while its record waits to be written, so a storm of them
// queues one write.
func (s *Service) RecordPanic(route string) {
	if route == "" {
		return
	}
	s.pendingMu.Lock()
	s.panics[route]++
	queued := s.panics[route] > 1
	s.pendingMu.Unlock()
	if queued {
		return
	}
	now := s.now()
	s.enqueue(func() {
		s.pendingMu.Lock()
		count := float64(s.panics[route])
		delete(s.panics, route)
		s.pendingMu.Unlock()
		if !s.Enabled() {
			return
		}
		doc, _ := s.journal.snapshot()
		for i := len(doc.Events) - 1; i >= 0; i-- {
			last := doc.Events[i]
			if now.Sub(last.Start) >= time.Hour {
				break
			}
			if last.Kind == KindError && last.Origin == OriginAutomatic && last.Title == "Request panic" && last.Details == route {
				last = cloneEvent(last)
				last.Stats["count"] += count
				s.logError(s.journal.Put(last))
				return
			}
		}
		event := automatic(KindError, now, "Request panic")
		event.Severity, event.Details = SeverityCritical, route
		event.Stats = map[string]float64{"count": count}
		s.logError(s.journal.Put(event))
	})
}

func (s *Service) RecordConfigLoad(failed bool) {
	if !s.Enabled() {
		return
	}
	now := s.now()
	s.enqueue(func() {
		s.logError(s.errorRange("Configuration failed to load", failed, now, now))
	})
}

func (s *Service) checkStorage(now time.Time) error {
	if s.options.StorageAvailable == nil {
		return nil
	}
	const title = "Analytics storage unavailable"
	if s.options.StorageAvailable() {
		s.storageDown = time.Time{}
		return s.errorRange(title, false, now, now)
	}
	if s.storageDown.IsZero() {
		s.storageDown = now
	}
	if now.Sub(s.storageDown) < 2*time.Minute {
		return nil
	}
	return s.errorRange(title, true, s.storageDown, now)
}

func (s *Service) errorRange(title string, open bool, start, now time.Time) error {
	doc, _ := s.journal.snapshot()
	for i := len(doc.Events) - 1; i >= 0; i-- {
		event := doc.Events[i]
		if event.Kind != KindError || event.Origin != OriginAutomatic || event.Title != title || !event.Ongoing {
			continue
		}
		if open {
			return nil
		}
		end := now
		if end.Before(event.Start) {
			end = event.Start
		}
		event.End, event.Ongoing = &end, false
		return s.journal.Put(event)
	}
	if !open {
		return nil
	}
	event := automatic(KindError, start, title)
	event.Severity, event.Ongoing = SeverityWarning, true
	return s.journal.Put(event)
}
