package benchmark

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	log "github.com/sirupsen/logrus"
)

const (
	sampleHistory = time.Hour
	eventHistory  = 200
	// streamedEvents is how many past events a new subscriber gets.
	streamedEvents   = 50
	subscriberBuffer = 64
	// telemetrySets is how many runs keep their full telemetry records.
	telemetrySets = 20
)

// liveState is what CPA knows only since it started: measurements, events and viewers.
type liveState struct {
	samples     []ResourceSample
	tries       map[string]*liveTry
	resourceErr string
	events      []Event
	lastEvent   int64
	online      bool
	subscribers map[chan StreamUpdate]struct{}
	// records waits to be written without holding the service lock.
	records []Telemetry
	prune   bool
}

// liveTry adds up one running task's measurements.
type liveTry struct {
	samples      int
	cpu, memory  float64
	peakCPU      float64
	memoryMB     int64
	peakMemoryMB int64
	workingAt    time.Time
}

func (l *liveState) finishTry(lease string) *TaskResources {
	try := l.tries[lease]
	delete(l.tries, lease)
	if try == nil || try.samples == 0 {
		return nil
	}
	count := float64(try.samples)
	return &TaskResources{AvgCPUPercent: try.cpu / count, PeakCPUPercent: try.peakCPU,
		AvgMemoryMB: int64(try.memory / count), PeakMemoryMB: try.peakMemoryMB, Samples: try.samples}
}

// recordSampleLocked keeps a poll's measurements of the machine and of known tasks.
func (s *Service) recordSampleLocked(request PollRequest, leases map[string]*Attempt, now time.Time) {
	for lease := range s.live.tries {
		if _, running := leases[lease]; !running {
			delete(s.live.tries, lease)
		}
	}
	if request.ResourceError != s.live.resourceErr {
		s.live.resourceErr = request.ResourceError
		if request.ResourceError != "" {
			log.WithField("error", fmt.Sprintf("%.300s", request.ResourceError)).Warn("the benchmark runner cannot measure its machine")
		}
	}
	if request.Resources == nil {
		return
	}
	sample := *request.Resources
	sample.At = now
	sample.Tasks = make([]TaskSample, 0, len(leases))
	for _, task := range request.Resources.Tasks {
		attempt := leases[task.Lease]
		if attempt == nil {
			continue
		}
		task.TargetID, task.Case = attempt.TargetID, attempt.Case
		sample.Tasks = append(sample.Tasks, task)
		if a := s.archive; a != nil {
			switch {
			case len(a.pending) < maxPendingSamples:
				setID, _, _ := strings.Cut(task.Lease, ":")
				a.pending = append(a.pending, logSample{SetID: setID, At: now, Task: task, Host: sample.Host})
				if a.dir == "" {
					a.signal()
				}
			case !a.sampleOverflow:
				a.sampleOverflow = true
				log.Warn("benchmark sample buffer is full")
			}
		}
		try := s.live.tries[task.Lease]
		if try == nil {
			if s.live.tries == nil {
				s.live.tries = make(map[string]*liveTry)
			}
			try = &liveTry{}
			s.live.tries[task.Lease] = try
		}
		if try.workingAt.IsZero() && task.Phase != PhaseStarting {
			try.workingAt = now
		}
		try.samples++
		try.cpu += task.CPUPercent
		try.memory += float64(task.MemoryMB)
		try.memoryMB = task.MemoryMB
		try.peakCPU = max(try.peakCPU, task.CPUPercent)
		try.peakMemoryMB = max(try.peakMemoryMB, task.PeakMemoryMB, task.MemoryMB)
	}
	keep := slices.IndexFunc(s.live.samples, func(old ResourceSample) bool { return now.Sub(old.At) < sampleHistory })
	if keep < 0 {
		keep = len(s.live.samples)
	}
	s.live.samples = append(slices.Clone(s.live.samples[keep:]), sample)
	s.notifyLocked(StreamUpdate{Samples: []ResourceSample{sample}})
}

func (s *Service) runnerOnlineLocked(now time.Time) bool {
	seen := s.doc.Runner.LastSeenAt
	return !seen.IsZero() && now.Sub(seen) <= runnerOnlineWindow
}

// trackRunnerLocked turns the runner appearing or going silent into an event.
func (s *Service) trackRunnerLocked(now time.Time) {
	online := s.runnerOnlineLocked(now)
	if online == s.live.online {
		return
	}
	s.live.online = online
	kind := EventRunnerOffline
	if online {
		kind = EventRunnerOnline
	}
	s.eventLocked(Event{Kind: kind})
	s.notifyLocked(StreamUpdate{})
}

func (s *Service) eventLocked(event Event) {
	s.live.lastEvent++
	event.ID, event.At = s.live.lastEvent, s.options.Now().UTC()
	s.live.events = append(slices.Clone(s.live.events[max(0, len(s.live.events)-eventHistory+1):]), event)
	s.notifyLocked(StreamUpdate{Events: []Event{event}})
}

// StreamUpdate is new data for a live viewer. An empty one means only that the status
// may have changed.
type StreamUpdate struct {
	Samples []ResourceSample
	Events  []Event
}

// Subscribe returns everything a new viewer needs and a channel of later updates. The
// channel is closed when the viewer reads too slowly.
func (s *Service) Subscribe() (StreamUpdate, <-chan StreamUpdate, func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	updates := make(chan StreamUpdate, subscriberBuffer)
	if s.live.subscribers == nil {
		s.live.subscribers = make(map[chan StreamUpdate]struct{})
	}
	s.live.subscribers[updates] = struct{}{}
	past := StreamUpdate{Samples: s.live.samples, Events: s.live.events[max(0, len(s.live.events)-streamedEvents):]}
	return past, updates, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.unsubscribeLocked(updates)
	}
}

func (s *Service) unsubscribeLocked(updates chan StreamUpdate) {
	if _, open := s.live.subscribers[updates]; open {
		delete(s.live.subscribers, updates)
		close(updates)
	}
}

func (s *Service) notifyLocked(update StreamUpdate) {
	for updates := range s.live.subscribers {
		select {
		case updates <- update:
		default:
			s.unsubscribeLocked(updates)
		}
	}
}

// recordTryLocked keeps the measurements and events of a try that did not pass.
func (s *Service) recordTryLocked(set *Set, attempt *Attempt) {
	lease := attempt.lease(set.ID)
	record := Telemetry{ID: attempt.logID(set.ID), Samples: []ResourceSample{}, Events: []Event{}}
	for _, sample := range s.live.samples {
		if sample.At.Before(attempt.StartedAt) || sample.At.After(attempt.EndedAt) {
			continue
		}
		sample.Tasks = slices.DeleteFunc(slices.Clone(sample.Tasks), func(task TaskSample) bool { return task.Lease != lease })
		record.Samples = append(record.Samples, sample)
	}
	for _, event := range s.live.events {
		own := event.TargetID == attempt.TargetID && (event.Case == "" || event.Case == attempt.Case)
		during := event.TargetID == "" && !event.At.After(attempt.EndedAt)
		if !event.At.Before(attempt.StartedAt) && (own || during) {
			record.Events = append(record.Events, event)
		}
	}
	attempt.Recorded = true
	s.live.records = append(s.live.records, record)
}

// recordSkipLocked keeps the last hour before tasks were given up. They share one record.
func (s *Service) recordSkipLocked(set *Set, attempts []*Attempt, now time.Time) {
	record := Telemetry{ID: attempts[0].logID(set.ID), Samples: slices.Clone(s.live.samples), Events: []Event{}}
	if record.Samples == nil {
		record.Samples = []ResourceSample{}
	}
	for _, event := range s.live.events {
		if now.Sub(event.At) <= sampleHistory && (event.TargetID == "" || event.TargetID == attempts[0].TargetID) {
			record.Events = append(record.Events, event)
		}
	}
	for _, attempt := range attempts {
		attempt.Recorded = true
	}
	s.live.records = append(s.live.records, record)
}

func (s *Service) telemetryDir() string {
	return filepath.Join(filepath.Dir(s.options.Path), "benchmark-telemetry")
}

// telemetryPath hashes the record ID, which contains characters file names cannot have.
func (s *Service) telemetryPath(id string) string {
	set, _, _ := strings.Cut(id, ":")
	sum := sha256.Sum256([]byte(id))
	return filepath.Join(s.telemetryDir(), set, hex.EncodeToString(sum[:16])+".json")
}

// flushTelemetry writes waiting records. A failed write loses only that record.
func (s *Service) flushTelemetry() {
	if s.options.Path == "" {
		return
	}
	s.mu.Lock()
	records, prune := s.live.records, s.live.prune
	keep := make(map[string]struct{})
	for _, set := range s.doc.Sets[max(0, len(s.doc.Sets)-telemetrySets):] {
		keep[set.ID] = struct{}{}
	}
	s.live.prune = false
	s.mu.Unlock()
	for _, record := range records {
		data, err := json.Marshal(record)
		if err == nil {
			err = writeFileAtomic(s.telemetryPath(record.ID), data)
		}
		if err != nil {
			log.WithError(err).WithField("task", record.ID).Warn("failed to keep benchmark telemetry")
		}
	}
	if len(records) > 0 {
		s.mu.Lock()
		s.live.records = slices.Clone(s.live.records[len(records):])
		s.mu.Unlock()
	}
	if !prune {
		return
	}
	entries, err := os.ReadDir(s.telemetryDir())
	if err != nil {
		return
	}
	for _, entry := range entries {
		// Only directories named like a run are CPA's.
		_, errName := time.Parse(setIDLayout, entry.Name())
		if _, kept := keep[entry.Name()]; kept || errName != nil || !entry.IsDir() {
			continue
		}
		if err = os.RemoveAll(filepath.Join(s.telemetryDir(), entry.Name())); err != nil {
			log.WithError(err).Warn("failed to remove old benchmark telemetry")
		}
	}
}

// Telemetry returns the full record of one log row.
func (s *Service) Telemetry(id string) (Telemetry, bool) {
	s.mu.Lock()
	for index := range s.live.records {
		if s.live.records[index].ID == id {
			record := s.live.records[index]
			s.mu.Unlock()
			return record, true
		}
	}
	name, _, _ := strings.Cut(id, ":")
	// The run must exist, which also keeps the ID from naming other directories.
	known := slices.ContainsFunc(s.doc.Sets, func(set *Set) bool { return set.ID == name })
	s.mu.Unlock()
	if !known || s.options.Path == "" {
		return Telemetry{}, false
	}
	data, err := os.ReadFile(s.telemetryPath(id))
	if err != nil {
		return Telemetry{}, false
	}
	var record Telemetry
	if err = json.Unmarshal(data, &record); err != nil || record.ID != id {
		return Telemetry{}, false
	}
	return record, true
}
