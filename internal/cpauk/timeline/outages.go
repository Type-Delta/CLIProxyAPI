package timeline

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/backend"
)

const (
	// An outage is a run of server or network errors without one success from the provider.
	outageMinErrors = 5
	outageMinLength = 5 * time.Minute
	// Runs this close together are one outage, even if a request got through in between.
	outageJoinGap = 15 * time.Minute
	// Errors further apart than this do not show that the provider was down all the time.
	outageMaxSilence = time.Hour
)

// outageTrack follows the current run of errors of one provider and its latest outage.
type outageTrack struct {
	First  time.Time `json:"first"`
	Last   time.Time `json:"last"`
	Errors int       `json:"errors"`
	Models []string  `json:"models,omitempty"`
	// InOutage says that the current run belongs to Outage.
	InOutage bool   `json:"in_outage,omitempty"`
	Outage   *Event `json:"outage,omitempty"`
}

// scanErrors takes the errors of one scan in time order and the last success of each provider.
// Errors from end on only tell whether the provider answered before them.
func (state *incidentState) scanErrors(errors []backend.ProviderError, successes map[string]time.Time, end time.Time, updated map[string]Event) {
	successes = maps.Clone(successes)
	later := make(map[string]bool)
	for _, item := range errors {
		if !item.At.Before(end) {
			if !later[item.Provider] {
				later[item.Provider], successes[item.Provider] = true, item.LastSuccess
			}
			continue
		}
		track := state.Outages[item.Provider]
		if track == nil {
			track = &outageTrack{}
			state.Outages[item.Provider] = track
		}
		if track.Errors != 0 && (!item.LastSuccess.Before(track.Last) || item.At.Sub(track.Last) > outageMaxSilence) {
			track.endRun(updated)
		}
		if track.Errors == 0 {
			track.First = item.At
		}
		track.Last = item.At
		track.Errors++
		track.Models = orderedStrings(append(track.Models, item.Model))
		track.record(item.Provider, updated)
	}
	for provider, track := range state.Outages {
		if track.Errors != 0 && (!successes[provider].Before(track.Last) || end.Sub(track.Last) > outageMaxSilence) {
			track.endRun(updated)
		}
		if track.Errors == 0 && (track.Outage == nil || end.Sub(*track.Outage.End) >= outageJoinGap) {
			delete(state.Outages, provider)
		}
	}
}

func (track *outageTrack) record(provider string, updated map[string]Event) {
	added := 1
	if !track.InOutage {
		if track.Errors < outageMinErrors || track.Last.Sub(track.First) < outageMinLength {
			return
		}
		added, track.InOutage = track.Errors, true
		if track.Outage == nil || track.First.Sub(*track.Outage.End) >= outageJoinGap {
			track.Outage = &Event{
				ID: fmt.Sprintf("outage:%s:%d", provider, track.First.Unix()), Kind: KindOutage, Class: ClassProvider,
				Start: track.First, Precision: PrecisionExact, Severity: SeverityCritical, Title: "Provider outage",
				Origin: OriginAutomatic, Subject: Subject{Providers: []string{provider}}, Stats: map[string]float64{},
			}
		}
	}
	outage := track.Outage
	outage.End, outage.Ongoing, outage.UpdatedAt = nil, true, track.Last
	outage.Stats = maps.Clone(outage.Stats)
	outage.Stats["failed"] += float64(added)
	outage.Subject.Models = orderedStrings(slices.Concat(outage.Subject.Models, track.Models))
	updated[outage.ID] = *outage
}

func (track *outageTrack) endRun(updated map[string]Event) {
	if track.InOutage {
		end := track.Last
		track.Outage.End, track.Outage.Ongoing = &end, false
		updated[track.Outage.ID] = *track.Outage
	}
	*track = outageTrack{Outage: track.Outage}
}

func overlaps(event Event, start, end time.Time) bool {
	return event.Start.Before(end) && (event.End == nil || event.End.After(start))
}

// endOverload stops counting an overload where an outage takes over, and drops an overload
// that was nothing but the beginning of the outage.
func (state *incidentState) endOverload(provider string, outage Event, at time.Time, updated map[string]Event) {
	key := "provider:" + provider
	track := state.Tracks[key]
	if track == nil {
		return
	}
	if track.Pending != nil {
		delete(state.Tracks, key)
		return
	}
	if track.Event.Start.Add(incidentBucketWidth).After(outage.Start) {
		delete(state.Tracks, key)
		delete(updated, track.Event.ID)
		return
	}
	state.closeIncident(key, track, at, updated)
	if event := updated[track.Event.ID]; event.End.After(outage.Start) {
		event.End = &outage.Start
		updated[event.ID] = event
	}
}
