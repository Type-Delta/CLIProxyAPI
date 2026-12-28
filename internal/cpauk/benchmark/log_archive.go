package benchmark

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	log "github.com/sirupsen/logrus"
)

const (
	archiveInterval = 2 * time.Second
	// A ClickHouse outage backs samples up on disk. This limit covers a local
	// disk outage as well and bounds memory for services without a state path.
	maxPendingSamples = 128 << 10
	sampleSpoolBatch  = 4096
)

type dirtyLogSet struct {
	all      bool
	attempts map[int]struct{}
}

func (a *logArchive) signal() {
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

// dirtyArchiveLocked marks an attempt or, with id < 0, every try of a set.
func (s *Service) dirtyArchiveLocked(set *Set, id int) {
	a := s.archive
	if a == nil {
		return
	}
	if id < 0 {
		a.dirty[set.ID] = &dirtyLogSet{all: true}
	} else {
		dirty := a.dirty[set.ID]
		if dirty == nil {
			dirty = &dirtyLogSet{attempts: make(map[int]struct{})}
			a.dirty[set.ID] = dirty
		}
		if !dirty.all {
			dirty.attempts[id] = struct{}{}
		}
	}
	a.signal()
}

func (s *Service) takeArchiveTries() (string, *dirtyLogSet, []archiveTry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, set := range s.doc.Sets {
		dirty := s.archive.dirty[set.ID]
		if dirty == nil {
			continue
		}
		delete(s.archive.dirty, set.ID)
		var rows []archiveTry
		add := func(attempt *Attempt, discarded bool) {
			entry := logEntry(set, attempt, false)
			if attempt.skipped() {
				entry.Case, entry.Repeat, entry.Try = attempt.Case, attempt.Repeat, attempt.Tries
				entry.StartedAt = time.Time{}
			}
			if attempt.State == AttemptSettling {
				entry.Result = string(attempt.Outcome)
			}
			title := set.CaseTitles[attempt.Case]
			if title == "" && set.SuiteRevision == s.doc.Runner.SuiteRevision {
				title = s.doc.Runner.CaseTitles[attempt.Case]
			}
			rows = append(rows, archiveTry{LogEntry: entry, caseTitle: title, suiteRevision: set.SuiteRevision,
				runState: set.State, counted: !discarded && !attempt.skipped() && attempt.State == AttemptDone})
		}
		for i := range set.Attempts {
			if _, marked := dirty.attempts[i]; !dirty.all && !marked {
				continue
			}
			attempt := &set.Attempts[i]
			for j := range attempt.Discarded {
				add(&attempt.Discarded[j], true)
			}
			if attempt.State != AttemptPending {
				add(attempt, false)
			}
		}
		return set.ID, dirty, rows
	}
	return "", nil, nil
}

func (s *Service) restoreArchiveTries(setID string, dirty *dirtyLogSet) {
	if dirty == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !slices.ContainsFunc(s.doc.Sets, func(set *Set) bool { return set.ID == setID }) {
		return
	}
	if current := s.archive.dirty[setID]; current != nil && !dirty.all {
		if !current.all {
			for id := range dirty.attempts {
				current.attempts[id] = struct{}{}
			}
		}
		return
	}
	s.archive.dirty[setID] = dirty
}

// runSampleSpool saves pending samples until ctx ends, then saves the rest.
func (s *Service) runSampleSpool(ctx context.Context) {
	ticker := time.NewTicker(archiveInterval)
	defer ticker.Stop()
	for {
		if err := s.spoolArchiveSamples(); err != nil {
			log.WithError(err).Warn("failed to spool benchmark samples")
		}
		select {
		case <-ctx.Done():
			if err := s.spoolArchiveSamples(); err != nil {
				log.WithError(err).Warn("failed to spool benchmark samples at shutdown")
			}
			return
		case <-ticker.C:
		}
	}
}

func (s *Service) runLogArchive(ctx context.Context) {
	a := s.archive
	for wait := archiveInterval; ctx.Err() == nil; {
		worked, err := s.flushArchive(ctx)
		if err != nil {
			if ctx.Err() == nil {
				log.WithError(err).Warn("failed to archive benchmark SQL rows")
			}
			// New samples and results queue up during the retry delay.
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
			case <-timer.C:
			}
			timer.Stop()
			wait = min(wait*2, time.Minute)
			continue
		}
		wait = archiveInterval
		if !worked {
			select {
			case <-ctx.Done():
			case <-a.wake:
			}
		}
	}
}

// spoolArchiveSamples makes pending measurements durable independently of ClickHouse.
func (s *Service) spoolArchiveSamples() error {
	for {
		s.mu.Lock()
		samples := slices.Clone(s.archive.pending[:min(len(s.archive.pending), sampleSpoolBatch)])
		s.mu.Unlock()
		if len(samples) == 0 {
			return nil
		}
		data, err := json.Marshal(samples)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(data)
		name := fmt.Sprintf("%d-%x.json", samples[0].At.UnixNano(), sum[:8])
		if err = writeFileAtomic(filepath.Join(s.archive.dir, name), data); err != nil {
			return err
		}
		s.mu.Lock()
		s.archive.pending = slices.Delete(s.archive.pending, 0, len(samples))
		s.archive.sampleOverflow = false
		s.mu.Unlock()
		s.archive.signal()
	}
}

func (s *Service) readArchiveSamples() ([]logSample, []string, error) {
	if s.archive.dir == "" {
		s.mu.Lock()
		defer s.mu.Unlock()
		return slices.Clone(s.archive.pending[:min(len(s.archive.pending), sampleSpoolBatch)]), nil, nil
	}
	dir, err := os.Open(s.archive.dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = dir.Close() }()
	var samples []logSample
	var files []string
	for len(samples) < sampleSpoolBatch && len(files) < 64 {
		entries, errRead := dir.ReadDir(1)
		if errors.Is(errRead, io.EOF) {
			break
		}
		if errRead != nil {
			return nil, nil, errRead
		}
		entry := entries[0]
		if !entry.Type().IsRegular() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		path := filepath.Join(s.archive.dir, entry.Name())
		data, errRead := os.ReadFile(path)
		if errRead != nil {
			return nil, nil, errRead
		}
		var batch []logSample
		if errRead = json.Unmarshal(data, &batch); errRead != nil {
			return nil, nil, fmt.Errorf("read sample spool %s: %w", entry.Name(), errRead)
		}
		samples, files = append(samples, batch...), append(files, path)
	}
	return samples, files, nil
}

func (s *Service) ackArchiveSamples(samples []logSample, files []string) error {
	if s.archive.dir == "" {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.archive.pending = slices.Delete(s.archive.pending, 0, len(samples))
		s.archive.sampleOverflow = false
	}
	for _, path := range files {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}
