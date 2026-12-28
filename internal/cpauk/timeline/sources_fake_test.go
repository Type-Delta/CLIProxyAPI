package timeline

import (
	"errors"
	"slices"

	"github.com/MoeForge/moego/json"
)

type sourceTestJournal struct {
	events map[string]Event
	state  map[string][]byte

	failCommit bool
}

func newSourceTestJournal() *sourceTestJournal {
	return &sourceTestJournal{events: make(map[string]Event), state: make(map[string][]byte)}
}

func (j *sourceTestJournal) Put(events ...Event) error {
	for _, event := range events {
		j.events[event.ID] = event
	}
	return nil
}

func (j *sourceTestJournal) Get(id string) (Event, bool) {
	event, ok := j.events[id]
	return event, ok
}

func (j *sourceTestJournal) Select(match func(*Event) bool) []Event {
	var result []Event
	for _, event := range j.events {
		if match(&event) {
			result = append(result, event)
		}
	}
	slices.SortFunc(result, func(a, b Event) int { return a.Start.Compare(b.Start) })
	return result
}

func (j *sourceTestJournal) Remove(ids ...string) error {
	for _, id := range ids {
		delete(j.events, id)
	}
	return nil
}

func (j *sourceTestJournal) LoadState(name string, out any) (bool, error) {
	data, ok := j.state[name]
	if !ok {
		return false, nil
	}
	return true, json.Unmarshal(data, out)
}

func (j *sourceTestJournal) SaveState(name string, value any) error {
	data, err := json.Marshal(value)
	if err == nil {
		j.state[name] = data
	}
	return err
}

func (j *sourceTestJournal) Commit(name string, value any, put []Event, remove []string) error {
	if j.failCommit {
		return errors.New("disk full")
	}
	return errors.Join(j.Remove(remove...), j.Put(put...), j.SaveState(name, value))
}
