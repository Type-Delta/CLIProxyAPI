package timeline

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/MoeForge/moego/json"
	log "github.com/sirupsen/logrus"
)

const (
	maxAutomatic = 20_000
	maxManual    = 5_000
)

var (
	ErrDisabled    = errors.New("analytics is disabled")
	ErrNotFound    = errors.New("timeline event not found")
	ErrConflict    = errors.New("only manual timeline events can be edited or deleted")
	ErrManualLimit = errors.New("manual timeline event limit reached")
)

type journalFile struct {
	Schema int                        `json:"schema_version"`
	Events []Event                    `json:"events"`
	State  map[string]json.RawMessage `json:"state"`
}

type fileJournal struct {
	mu       sync.Mutex
	path     string
	enabled  func() bool
	corrupt  bool
	doc      journalFile
	revision uint64
}

func openJournal(path string, enabled func() bool) (*fileJournal, error) {
	j := &fileJournal{path: path, enabled: enabled, doc: journalFile{Schema: 1, Events: []Event{}, State: map[string]json.RawMessage{}}}
	var disk journalFile
	data, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return nil, fmt.Errorf("read timeline journal: %w", err)
	case json.Unmarshal(data, &disk) != nil || disk.Schema != 1:
		log.Error("timeline journal is corrupt or has an unsupported schema")
		j.corrupt = true
		if enabled() {
			j.quarantine()
		}
	default:
		if disk.State == nil {
			disk.State = map[string]json.RawMessage{}
		}
		slices.SortFunc(disk.Events, compareEvents)
		disk.Events = trimAutomatic(disk.Events)
		j.doc = disk
	}
	return j, nil
}

func (j *fileJournal) quarantine() {
	suffix := time.Now().UTC().Format("20060102T150405.000000000")
	if err := os.Rename(j.path, j.path+".corrupt-"+suffix); err != nil {
		log.WithError(err).Error("failed to preserve corrupt timeline journal")
		return
	}
	j.corrupt = false
}

func compareEvents(a, b Event) int {
	if order := a.Start.Compare(b.Start); order != 0 {
		return order
	}
	return cmp.Compare(a.ID, b.ID)
}

func cloneEvent(e Event) Event {
	if e.End != nil {
		end := *e.End
		e.End = &end
	}
	e.Subject.Models = slices.Clone(e.Subject.Models)
	e.Subject.Providers = slices.Clone(e.Subject.Providers)
	e.Changes = slices.Clone(e.Changes)
	e.Links = slices.Clone(e.Links)
	e.Stats = maps.Clone(e.Stats)
	return e
}

func (j *fileJournal) snapshot() (journalFile, uint64) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.doc, j.revision
}

func (j *fileJournal) Get(id string) (Event, bool) {
	doc, _ := j.snapshot()
	for _, event := range doc.Events {
		if event.ID == id {
			return cloneEvent(event), true
		}
	}
	return Event{}, false
}

func (j *fileJournal) Select(match func(*Event) bool) []Event {
	doc, _ := j.snapshot()
	events := make([]Event, 0)
	for _, event := range doc.Events {
		event = cloneEvent(event)
		if match == nil || match(&event) {
			events = append(events, event)
		}
	}
	return events
}

func (j *fileJournal) Put(events ...Event) error {
	return j.update(events, nil, false, "", nil)
}

func (j *fileJournal) Remove(ids ...string) error {
	return j.update(nil, ids, false, "", nil)
}

func (j *fileJournal) LoadState(name string, out any) (bool, error) {
	doc, _ := j.snapshot()
	raw, ok := doc.State[name]
	if !ok {
		return false, nil
	}
	return true, json.Unmarshal(raw, out)
}

func (j *fileJournal) SaveState(name string, value any) error {
	return j.update(nil, nil, false, name, value)
}

func (j *fileJournal) Commit(name string, value any, put []Event, remove []string) error {
	return j.update(put, remove, false, name, value)
}

// update writes the next immutable snapshot before publishing it to readers.
// Manual replacements and deletions must resolve to existing manual records.
func (j *fileJournal) update(events []Event, remove []string, manual bool, state string, value any) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !j.enabled() {
		return ErrDisabled
	}
	next := j.doc
	changed := len(events)+len(remove) != 0
	if changed {
		byID := make(map[string]Event, len(next.Events)+len(events))
		for _, e := range next.Events {
			byID[e.ID] = e
		}
		mutableOrigin := OriginAutomatic
		if manual {
			mutableOrigin = OriginManual
		}
		for _, id := range remove {
			current, exists := byID[id]
			if !exists {
				if manual {
					return ErrNotFound
				}
				continue
			}
			if current.Origin != mutableOrigin {
				return ErrConflict
			}
			delete(byID, id)
		}
		for _, event := range events {
			if current, exists := byID[event.ID]; exists && current.Origin != mutableOrigin {
				return ErrConflict
			}
			if (event.Origin == OriginManual) != manual {
				return ErrConflict
			}
			byID[event.ID] = cloneEvent(event)
		}
		next.Events = make([]Event, 0, len(byID))
		count := 0
		for _, event := range byID {
			if event.Origin == OriginManual {
				count++
			}
			next.Events = append(next.Events, event)
		}
		if count > maxManual {
			return ErrManualLimit
		}
		slices.SortFunc(next.Events, compareEvents)
		next.Events = trimAutomatic(next.Events)
	}
	if state != "" {
		data, err := json.Marshal(value)
		if err != nil {
			return err
		}
		next.State = maps.Clone(next.State)
		next.State[state] = data
	}
	if !changed && state == "" {
		return nil
	}
	if j.corrupt {
		j.quarantine()
		if j.corrupt {
			return errors.New("cannot preserve corrupt timeline journal")
		}
	}
	if err := writeTimelineFile(j.path, next); err != nil {
		return fmt.Errorf("write timeline journal: %w", err)
	}
	j.doc = next
	if changed {
		j.revision++
	}
	return nil
}

func trimAutomatic(events []Event) []Event {
	count := 0
	for _, event := range events {
		if event.Origin == OriginAutomatic {
			count++
		}
	}
	excess := count - maxAutomatic
	if excess <= 0 {
		return events
	}
	return slices.DeleteFunc(events, func(event Event) bool {
		if excess > 0 && event.Origin == OriginAutomatic {
			excess--
			return true
		}
		return false
	})
}

func writeTimelineFile(path string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	file, err := os.CreateTemp(dir, ".timeline-*")
	if err != nil {
		return err
	}
	name := file.Name()
	defer func() {
		if errRemove := os.Remove(name); errRemove != nil && !errors.Is(errRemove, os.ErrNotExist) {
			log.WithError(errRemove).Warn("failed to remove temporary timeline file")
		}
	}()
	_, err = file.Write(data)
	if err == nil {
		err = file.Sync()
	}
	if errClose := file.Close(); err == nil {
		err = errClose
	}
	if err != nil {
		return err
	}
	return os.Rename(name, path)
}
