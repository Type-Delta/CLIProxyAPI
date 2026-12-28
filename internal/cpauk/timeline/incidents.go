package timeline

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/backend"
)

const (
	incidentStateName   = "incidents"
	incidentRuleVersion = 1
	incidentBucketWidth = 5 * time.Minute
	// Read a day per query and give late usage events time to arrive.
	incidentScanLimit = 24 * time.Hour
	incidentScanLag   = 10 * time.Minute
	// Two bad buckets out of three filter isolated spikes while allowing a brief recovery.
	incidentWindow = 3 * incidentBucketWidth
	// Overloads come and go for hours. A shorter pause belongs to the same incident.
	incidentQuietTime = time.Hour
	// Bound stale incidents when a route goes idle and cannot confirm recovery.
	incidentIdleLimit = 6 * time.Hour
	// An overloaded provider still serves some requests. See outages.go for when it serves none.
	overloadMinFailures = 5
	overloadMinRate     = 30
	networkMinFailures  = 8
	// After a failure CPA answers the next requests itself until a cooldown ends, so a provider
	// that is down gets about one request a minute. The answers CPA replayed count towards the
	// minimum once this many requests really failed.
	confirmingFailures = 2
	networkMinRate     = 50
)

type IncidentReader interface {
	EarliestRawEvent(context.Context) (time.Time, error)
	ProviderFailureBuckets(context.Context, time.Time, time.Time) ([]backend.FailureBucket, error)
	// ProviderErrors lists server and network errors in time order, and the last success of
	// each provider in the range.
	ProviderErrors(context.Context, time.Time, time.Time) ([]backend.ProviderError, map[string]time.Time, error)
}

type IncidentRecorder struct {
	journal   Journal
	reader    IncidentReader
	now       func() time.Time
	mu        sync.Mutex
	available atomic.Bool
}

func NewIncidentRecorder(journal Journal, reader IncidentReader, now func() time.Time) *IncidentRecorder {
	if now == nil {
		now = time.Now
	}
	return &IncidentRecorder{journal: journal, reader: reader, now: now}
}

type incidentState struct {
	Since        time.Time                 `json:"since"`
	ScannedUntil time.Time                 `json:"scanned_until"`
	RuleVersion  int                       `json:"rule_version"`
	Tracks       map[string]*incidentTrack `json:"tracks"`
	Outages      map[string]*outageTrack   `json:"outages"`
}

type incidentTrack struct {
	Event   Event            `json:"event"`
	Pending []incidentSample `json:"pending,omitempty"`
	Quiet   []incidentSample `json:"quiet,omitempty"`
	LastBad time.Time        `json:"last_bad"`
}

type incidentSample struct {
	At               time.Time
	Attempts, Failed int64
	// Replayed requests failed without reaching the provider and are no attempts.
	Replayed          int64
	Models, Providers []string
}

func (r *IncidentRecorder) Coverage(context.Context) []Coverage {
	var state incidentState
	_, err := r.journal.LoadState(incidentStateName, &state)
	coverage := Coverage{Source: incidentStateName, Available: err == nil && r.available.Load()}
	if !state.Since.IsZero() {
		coverage.Since = &state.Since
	}
	return []Coverage{coverage}
}

// Run scans everything since the last run, a day at a time, and saves its position after
// each day so a restart continues a long backfill where it stopped.
func (r *IncidentRecorder) Run(ctx context.Context) (err error) {
	if r.reader == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	defer func() { r.available.Store(err == nil) }()
	for {
		done, err := r.scanDay(ctx)
		if done || err != nil {
			return err
		}
	}
}

func (r *IncidentRecorder) scanDay(ctx context.Context) (done bool, err error) {
	if err := ctx.Err(); err != nil {
		return true, err
	}
	var state incidentState
	if _, err := r.journal.LoadState(incidentStateName, &state); err != nil {
		return true, err
	}
	rescan := state.RuleVersion != incidentRuleVersion
	until := r.now().UTC().Add(-incidentScanLag).Truncate(incidentBucketWidth)
	start := state.ScannedUntil
	if start.IsZero() || rescan {
		first, err := r.reader.EarliestRawEvent(ctx)
		if err != nil || first.IsZero() {
			return true, err
		}
		start = first.UTC().Truncate(incidentBucketWidth)
		state = incidentState{Since: start, RuleVersion: incidentRuleVersion, Tracks: make(map[string]*incidentTrack)}
	}
	if !start.Before(until) {
		return true, nil
	}
	end := until
	if limit := start.Add(incidentScanLimit); limit.Before(end) {
		end = limit
	}
	buckets, err := r.reader.ProviderFailureBuckets(ctx, start, end)
	if err != nil {
		return true, err
	}
	providerErrors, successes, err := r.reader.ProviderErrors(ctx, start, end)
	if err != nil {
		return true, err
	}

	if rescan {
		if err := r.replaceIncidentRange(start); err != nil {
			return true, err
		}
	}
	if state.Tracks == nil {
		state.Tracks = make(map[string]*incidentTrack)
	}
	if state.Outages == nil {
		state.Outages = make(map[string]*outageTrack)
	}
	byTime := make(map[time.Time][]backend.FailureBucket)
	for _, bucket := range buckets {
		at := bucket.Start.UTC()
		byTime[at] = append(byTime[at], bucket)
	}
	updated := make(map[string]Event)
	state.scanErrors(providerErrors, successes, end, updated)
	outages := state.outages(updated)
	var remove []string
	for at := start; at.Before(end); at = at.Add(incidentBucketWidth) {
		remove = append(remove, state.scanBucket(at, byTime[at], outages, updated)...)
	}
	remove = append(remove, state.dropNetworkOutages(updated)...)
	if len(remove) != 0 {
		if err := r.journal.Remove(remove...); err != nil {
			return true, err
		}
	}
	if len(updated) != 0 {
		if err := r.journal.Put(slices.Collect(maps.Values(updated))...); err != nil {
			return true, err
		}
	}
	state.ScannedUntil = end
	return !end.Before(until), r.journal.SaveState(incidentStateName, state)
}

// A rule upgrade rebuilds the covered range. Keep the recorded portion of
// incidents that began before the remaining raw data.
func (r *IncidentRecorder) replaceIncidentRange(start time.Time) error {
	old := r.journal.Select(func(event *Event) bool {
		return event.Origin == OriginAutomatic &&
			(event.Kind == KindNetwork || event.Kind == KindOverload || event.Kind == KindOutage) &&
			(!event.Start.Before(start) || event.Ongoing || event.End != nil && event.End.After(start))
	})
	var remove []string
	var clipped []Event
	for _, event := range old {
		if event.Start.Before(start) {
			event.Ongoing = false
			event.End = &start
			event.Stats = nil
			clipped = append(clipped, event)
		} else {
			remove = append(remove, event.ID)
		}
	}
	if len(clipped) != 0 {
		if err := r.journal.Put(clipped...); err != nil {
			return err
		}
	}
	if len(remove) != 0 {
		return r.journal.Remove(remove...)
	}
	return nil
}

// scanBucket returns the IDs of recorded overloads that turned out to be outages.
func (state *incidentState) scanBucket(at time.Time, buckets []backend.FailureBucket, outages, updated map[string]Event) (remove []string) {
	// Requests that CPA answered itself are stored as provider "cpa" and say nothing here.
	buckets = slices.DeleteFunc(slices.Clone(buckets), func(bucket backend.FailureBucket) bool { return bucket.Provider == "cpa" })
	serverErrors := []string{"provider.overloaded", "provider.unavailable", "provider.timeout"}
	connections := []string{"provider.connection", "cpa.network"}
	providers, unreachable := 0, 0
	for _, bucket := range buckets {
		// A provider that got nothing but replayed errors has no attempts.
		if bucket.Provider != "" && bucket.Attempts != 0 {
			providers++
			if lost := bucketSample(at, bucket, connections); lost.Failed*100 >= networkMinRate*lost.Attempts {
				unreachable++
			}
		}
	}
	// When no provider can be reached, the network on CPA's side is down. With one provider in
	// use there is nothing to compare, so CPA's own network errors decide.
	networkDown := unreachable == providers
	if providers < 2 {
		networkDown, serverErrors, connections = true, append(serverErrors, "provider.connection"), []string{"cpa.network"}
	}
	network := incidentSample{At: at}
	for _, bucket := range buckets {
		network.Attempts += bucket.Attempts
		classes := serverErrors
		if networkDown {
			lost := bucketSample(at, bucket, connections)
			network.Failed += lost.Failed
			network.Models = append(network.Models, lost.Models...)
			if lost.Failed != 0 && bucket.Provider != "" {
				network.Providers = append(network.Providers, bucket.Provider)
			}
		} else {
			classes = slices.Concat(serverErrors, connections)
		}
		if bucket.Provider == "" {
			continue
		}
		down := false
		for _, outage := range outages {
			if outage.Subject.Providers[0] == bucket.Provider && overlaps(outage, at, at.Add(incidentBucketWidth)) {
				down = true
				if id := state.endOverload(bucket.Provider, outage, at, updated); id != "" {
					remove = append(remove, id)
				}
			}
		}
		if down {
			continue
		}
		sample := bucketSample(at, bucket, classes)
		sample.Providers = []string{bucket.Provider}
		sample.Replayed = bucket.Failures["cached.overloaded"] + bucket.Failures["cached.other"]
		state.observe(KindOverload, bucket.Provider, sample, overloadMinFailures, overloadMinRate, updated)
	}
	state.observe(KindNetwork, "", network, networkMinFailures, networkMinRate, updated)
	for key, track := range state.Tracks {
		if track.Pending != nil {
			if at.Sub(track.Pending[0].At) >= incidentWindow-incidentBucketWidth {
				delete(state.Tracks, key)
			}
			continue
		}
		if at.Sub(track.LastBad) >= incidentIdleLimit {
			state.closeIncident(key, track, at.Add(incidentBucketWidth), updated)
		}
	}
	return remove
}

// bucketSample counts the failures of the given classes.
func bucketSample(at time.Time, bucket backend.FailureBucket, classes []string) incidentSample {
	sample := incidentSample{At: at, Attempts: bucket.Attempts}
	for _, class := range classes {
		sample.Failed += bucket.Failures[class]
		sample.Models = append(sample.Models, bucket.Models[class]...)
	}
	return sample
}

func (s incidentSample) reaches(minFailures, minRate int64) bool {
	return s.Failed >= confirmingFailures && s.Failed+s.Replayed >= minFailures && s.Failed*100 >= minRate*s.Attempts
}

func (state *incidentState) observe(kind Kind, provider string, sample incidentSample, minFailures, minRate int64, updated map[string]Event) {
	key := "provider:" + provider
	if kind == KindNetwork {
		key = string(kind)
	}
	track := state.Tracks[key]
	bad := sample.reaches(minFailures, minRate)
	if track == nil {
		if bad {
			state.Tracks[key] = &incidentTrack{Pending: []incidentSample{sample}}
		}
		return
	}
	if track.Pending != nil {
		if !bad {
			track.Pending = append(track.Pending, sample)
			return
		}
		first := track.Pending[0]
		severity, title, class := SeverityWarning, "Provider overloaded", ClassProvider
		if kind == KindNetwork {
			severity, title, class = SeverityCritical, "CPA network issue", ClassCPA
		}
		track.Event = Event{
			ID: fmt.Sprintf("%s:%d", key, first.At.Unix()), Kind: kind, Class: class,
			Start: first.At, Ongoing: true, Precision: PrecisionExact, Severity: severity,
			Title: title, Origin: OriginAutomatic, Stats: make(map[string]float64),
		}
		for _, pending := range track.Pending {
			track.addSample(pending)
		}
		track.Pending = nil
	}
	end := sample.At.Add(incidentBucketWidth)
	if !bad {
		// End at the last bad bucket. Only include later samples in the
		// incident's totals if another bad bucket extends its range.
		if sample.Attempts >= minFailures && sample.At.Sub(track.LastBad) >= incidentQuietTime {
			state.closeIncident(key, track, end, updated)
		} else if sample.Attempts != 0 {
			track.Quiet = append(track.Quiet, sample)
		}
		return
	}
	for _, quiet := range track.Quiet {
		track.addSample(quiet)
	}
	track.Quiet = nil
	track.LastBad = sample.At
	track.addSample(sample)
	event := track.Event
	event.UpdatedAt = end
	event.Stats = maps.Clone(event.Stats)
	updated[event.ID] = event
}

func (state *incidentState) closeIncident(key string, track *incidentTrack, at time.Time, updated map[string]Event) {
	event := track.Event
	end := track.LastBad.Add(incidentBucketWidth)
	event.End, event.Ongoing, event.UpdatedAt = &end, false, at
	updated[event.ID] = event
	delete(state.Tracks, key)
}

func (track *incidentTrack) addSample(sample incidentSample) {
	stats := track.Event.Stats
	stats["attempts"] += float64(sample.Attempts)
	stats["failed"] += float64(sample.Failed)
	if sample.Attempts != 0 {
		stats["peak_failure_rate"] = max(stats["peak_failure_rate"], float64(sample.Failed)/float64(sample.Attempts))
	}
	if sample.Failed != 0 {
		track.Event.Subject.Models = orderedStrings(append(slices.Clone(track.Event.Subject.Models), sample.Models...))
		track.Event.Subject.Providers = orderedStrings(append(slices.Clone(track.Event.Subject.Providers), sample.Providers...))
	}
}

func orderedStrings(values []string) []string {
	slices.Sort(values)
	return slices.Compact(values)
}
