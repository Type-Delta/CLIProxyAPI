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
func (state *incidentState) scanErrors(errors []backend.ProviderError, successes map[string]time.Time, end time.Time, updated map[string]Event) {
	for _, item := range errors {
		track := state.Outages[item.Provider]
		if track == nil {
			track = &outageTrack{}
			state.Outages[item.Provider] = track
		}
		if track.Errors != 0 && (!item.LastSuccess.Before(track.Last) || item.At.Sub(track.Last) > outageMaxSilence) {
			track.endRun(end, updated)
		}
		if track.Errors == 0 {
			track.First = item.At
		}
		track.Last = item.At
		track.Errors++
		track.Models = orderedStrings(append(track.Models, item.Model))
		track.record(item.Provider, end, updated)
	}
	for provider, track := range state.Outages {
		if track.Errors != 0 && (successes[provider].After(track.Last) || end.Sub(track.Last) > outageMaxSilence) {
			track.endRun(end, updated)
		}
		if track.Errors == 0 && (track.Outage == nil || end.Sub(*track.Outage.End) > outageJoinGap) {
			delete(state.Outages, provider)
		}
	}
}

func (track *outageTrack) record(provider string, at time.Time, updated map[string]Event) {
	added := 1
	if !track.InOutage {
		if track.Errors < outageMinErrors || track.Last.Sub(track.First) < outageMinLength {
			return
		}
		added, track.InOutage = track.Errors, true
		if track.Outage == nil || track.First.Sub(*track.Outage.End) > outageJoinGap {
			track.Outage = &Event{
				ID: fmt.Sprintf("outage:%s:%d", provider, track.First.Unix()), Kind: KindOutage, Class: ClassProvider,
				Start: track.First, Precision: PrecisionExact, Severity: SeverityCritical, Title: "Provider outage",
				Origin: OriginAutomatic, Subject: Subject{Providers: []string{provider}}, Stats: map[string]float64{},
			}
		}
	}
	outage := track.Outage
	outage.End, outage.Ongoing, outage.UpdatedAt = nil, true, at
	outage.Stats = maps.Clone(outage.Stats)
	outage.Stats["failed"] += float64(added)
	outage.Subject.Models = orderedStrings(slices.Concat(outage.Subject.Models, track.Models))
	updated[outage.ID] = *outage
}

func (track *outageTrack) endRun(at time.Time, updated map[string]Event) {
	if track.InOutage {
		end := track.Last
		track.Outage.End, track.Outage.Ongoing, track.Outage.UpdatedAt = &end, false, at
		updated[track.Outage.ID] = *track.Outage
	}
	*track = outageTrack{Outage: track.Outage}
}

// outages lists what this scan found together with what is still open from earlier ones.
func (state *incidentState) outages(updated map[string]Event) map[string]Event {
	result := make(map[string]Event)
	for id, event := range updated {
		if event.Kind == KindOutage {
			result[id] = event
		}
	}
	for _, track := range state.Outages {
		if track.Outage != nil {
			result[track.Outage.ID] = *track.Outage
		}
	}
	return result
}

func overlaps(event Event, start, end time.Time) bool {
	return event.Start.Before(end) && (event.End == nil || event.End.After(start))
}

// endOverload stops counting an overload where an outage takes over, and returns the ID of an
// overload that was nothing but the beginning of the outage.
func (state *incidentState) endOverload(provider string, outage Event, at time.Time, updated map[string]Event) (remove string) {
	key := "provider:" + provider
	track := state.Tracks[key]
	if track == nil {
		return ""
	}
	if track.Pending != nil {
		delete(state.Tracks, key)
		return ""
	}
	if track.Event.Start.Add(incidentBucketWidth).After(outage.Start) {
		delete(state.Tracks, key)
		delete(updated, track.Event.ID)
		return track.Event.ID
	}
	state.closeIncident(key, track, at, updated)
	if event := updated[track.Event.ID]; event.End.After(outage.Start) {
		event.End = &outage.Start
		updated[event.ID] = event
	}
	return ""
}

// dropNetworkOutages returns outages that were CPA's own network: while that is down, every
// provider in use seems to be.
func (state *incidentState) dropNetworkOutages(updated map[string]Event) (remove []string) {
	var issues []Event
	for _, event := range updated {
		if event.Kind == KindNetwork {
			issues = append(issues, event)
		}
	}
	if track := state.Tracks[string(KindNetwork)]; track != nil && track.Pending == nil {
		event, end := track.Event, track.LastBad.Add(incidentBucketWidth)
		event.End = &end
		issues = append(issues, event)
	}
	for id, outage := range state.outages(updated) {
		if !slices.ContainsFunc(issues, func(issue Event) bool {
			end := issue.UpdatedAt
			if issue.End != nil {
				end = *issue.End
			}
			return overlaps(outage, issue.Start, end)
		}) {
			continue
		}
		remove = append(remove, id)
		delete(updated, id)
		for provider, track := range state.Outages {
			if track.Outage != nil && track.Outage.ID == id {
				delete(state.Outages, provider)
			}
		}
	}
	return remove
}
