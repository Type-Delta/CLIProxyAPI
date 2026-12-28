package timeline

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

type Options struct {
	Path              string
	Version           string
	Now               func() time.Time
	Enabled           func() bool
	Sources           []Source
	StoreCredentialID func() bool
	ConfigHash        string
	Credentials       func() []Credential
	StorageAvailable  func() bool
}

type sourceSnapshot struct {
	source   Source
	events   []Event
	coverage Coverage
}

type snapshot struct {
	events    []Event
	coverage  []Coverage
	revision  string
	generated time.Time
}

type recorder struct {
	coverage func(context.Context) []Coverage
	running  bool
	name     string
	every    time.Duration
	run      func(context.Context) error
	next     time.Time
}

type Service struct {
	options Options
	journal *fileJournal

	cacheMu        sync.Mutex
	sources        []sourceSnapshot
	cached         snapshot
	cacheVersion   uint64
	journalVersion uint64
	checked        time.Time
	instance       string

	recordersMu  sync.Mutex
	recorderJobs sync.WaitGroup
	recorders    []*recorder

	pendingMu sync.Mutex
	pending   []func()
	panics    map[string]int
	wake      chan struct{}

	runMu               sync.Mutex
	run                 runState
	configHash          string
	coverage            map[string]time.Time
	lastCredentialCheck time.Time
	credentialChanges   map[string]pendingCredential
	storageDown         time.Time
}

func New(options Options) (*Service, error) {
	if options.Path == "" {
		return nil, errors.New("timeline journal path is required")
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	if options.Enabled == nil {
		options.Enabled = func() bool { return true }
	}
	if options.StoreCredentialID == nil {
		options.StoreCredentialID = func() bool { return false }
	}
	journal, err := openJournal(options.Path, options.Enabled)
	if err != nil {
		return nil, err
	}
	service := &Service{
		options: options, journal: journal, instance: rand.Text(), configHash: options.ConfigHash,
		coverage: make(map[string]time.Time), credentialChanges: make(map[string]pendingCredential), wake: make(chan struct{}, 1),
		panics: make(map[string]int),
	}
	if _, errState := journal.LoadState("coverage", &service.coverage); errState != nil || service.coverage == nil {
		service.coverage = make(map[string]time.Time)
	}
	for _, source := range options.Sources {
		service.sources = append(service.sources, sourceSnapshot{source: source})
	}
	return service, nil
}

func (s *Service) now() time.Time   { return s.options.Now().UTC() }
func (s *Service) Enabled() bool    { return s.options.Enabled() }
func (s *Service) Journal() Journal { return s.journal }

func (s *Service) merged(ctx context.Context) snapshot {
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()
	now := s.now()
	doc, revision := s.journal.snapshot()
	refresh := s.checked.IsZero() || revision != s.journalVersion || now.Sub(s.checked) >= 30*time.Second
	coverage := localCoverage(doc)
	if !refresh &&
		reflect.DeepEqual(s.cached.coverage[:len(coverage)], coverage) {
		return s.cached
	}
	changed := revision != s.journalVersion || s.cached.revision == ""
	sources := s.sources
	if refresh {
		sources = slices.Clone(sources)
	}
	for i := range sources {
		src := &sources[i]
		if refresh {
			events, err := src.source.Events(ctx)
			if ctx.Err() != nil {
				return s.cached
			}
			status := src.source.Coverage(ctx)
			if ctx.Err() != nil {
				return s.cached
			}
			if err != nil {
				status.Available = false
				if status.Since == nil {
					status.Since = src.coverage.Since
				}
			} else if len(src.events) != len(events) || len(events) != 0 && !reflect.DeepEqual(src.events, events) {
				src.events = make([]Event, len(events))
				for i, event := range events {
					src.events[i] = cloneEvent(event)
				}
				changed = true
			}
			src.coverage = status
		}
		coverage = append(coverage, src.coverage)
	}
	s.recordersMu.Lock()
	recorders := slices.Clone(s.recorders)
	s.recordersMu.Unlock()
	for _, job := range recorders {
		if job.coverage != nil {
			coverage = append(coverage, job.coverage(ctx)...)
		}
	}
	if refresh {
		s.sources = sources
		s.checked = now
	}
	if !changed && reflect.DeepEqual(s.cached.coverage, coverage) {
		return s.cached
	}
	events := slices.Clone(doc.Events)
	for _, src := range s.sources {
		events = append(events, src.events...)
	}
	slices.SortFunc(events, compareEvents)
	s.cacheVersion++
	s.journalVersion = revision
	s.cached = snapshot{
		events: events, coverage: coverage, generated: now,
		revision: fmt.Sprintf("%s-%d", s.instance, s.cacheVersion),
	}
	return s.cached
}

func (s *Service) Event(ctx context.Context, id string) (Event, bool) {
	if event, ok := s.journal.Get(id); ok {
		return s.visibleEvent(event), true
	}
	for _, event := range s.merged(ctx).events {
		if event.ID == id {
			return s.visibleEvent(event), true
		}
	}
	return Event{}, false
}

func (s *Service) visibleEvent(event Event) Event {
	if !s.options.StoreCredentialID() {
		event.Subject.CredentialID = ""
		event.Subject.CredentialLabel = ""
	}
	return cloneEvent(event)
}

func (s *Service) AddRecorder(name string, every time.Duration, run func(context.Context) error, coverage ...func(context.Context) []Coverage) {
	if every <= 0 || run == nil {
		return
	}
	s.recordersMu.Lock()
	defer s.recordersMu.Unlock()
	job := &recorder{name: name, every: every, run: run}
	if len(coverage) != 0 {
		job.coverage = coverage[0]
	}
	s.recorders = append(s.recorders, job)
}

func (s *Service) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	defer s.recorderJobs.Wait()
	s.tick(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.tick(ctx)
		case <-s.wake:
			s.drain()
		}
	}
}

func (s *Service) tick(ctx context.Context) {
	if !s.Enabled() {
		s.runMu.Lock()
		s.storageDown = time.Time{}
		clear(s.credentialChanges)
		s.lastCredentialCheck = time.Time{}
		s.runMu.Unlock()
		return
	}
	now := s.now()
	s.runMu.Lock()
	s.logError(s.heartbeat(now))
	s.logError(s.checkCredentials(now))
	s.logError(s.checkStorage(now))
	s.runMu.Unlock()
	s.drain()
	if ctx.Err() != nil || !s.Enabled() {
		return
	}
	s.recordersMu.Lock()
	defer s.recordersMu.Unlock()
	for _, job := range s.recorders {
		if job.running || now.Before(job.next) {
			continue
		}
		job.running = true
		job.next = now.Add(job.every)
		s.recorderJobs.Go(func() {
			ok := runRecorder(ctx, job)
			s.recordersMu.Lock()
			job.running = false
			if !ok {
				job.next = time.Time{}
			}
			s.recordersMu.Unlock()
		})
	}
}

// runRecorder reports whether the run succeeded. A failed one is tried again on the next tick,
// because analytics is usually still starting when the first run happens.
func runRecorder(ctx context.Context, job *recorder) (ok bool) {
	defer func() {
		if recover() != nil {
			log.WithField("recorder", job.name).Error("timeline recorder panicked")
			ok = false
		}
	}()
	err := job.run(ctx)
	if err != nil && ctx.Err() == nil && !errors.Is(err, ErrDisabled) {
		log.WithError(err).WithField("recorder", job.name).Debug("timeline recorder failed")
	}
	return err == nil
}

func (s *Service) enqueue(work func()) {
	s.pendingMu.Lock()
	s.pending = append(s.pending, work)
	s.pendingMu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Service) drain() {
	s.pendingMu.Lock()
	pending := s.pending
	s.pending = nil
	s.pendingMu.Unlock()
	s.runMu.Lock()
	defer s.runMu.Unlock()
	for _, work := range pending {
		work()
	}
}

func (s *Service) logError(err error) {
	if err != nil && !errors.Is(err, ErrDisabled) {
		log.WithError(err).Warn("timeline recorder could not persist progress")
	}
}

func automatic(kind Kind, now time.Time, title string) Event {
	return Event{ID: rand.Text(), Class: ClassCPA, Kind: kind, Start: now,
		Precision: PrecisionExact, Severity: SeverityInfo, Origin: OriginAutomatic, Title: title}
}
