package timeline

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/backend"
)

const (
	incidentStateName   = "incidents"
	incidentRuleVersion = 4
	incidentBucketWidth = 5 * time.Minute
	// Read a day per query and give late usage events time to arrive.
	incidentScanLimit = 24 * time.Hour
	incidentScanLag   = 10 * time.Minute
	// How much of the past each scan goes over again. It covers the time until an outage is
	// certain, which is up to four errors an hour apart, and requests that took hours.
	incidentReplay = 6 * time.Hour
	// Two bad buckets out of three filter isolated spikes while allowing a brief recovery.
	incidentWindow = 3 * incidentBucketWidth
	// Overloads come and go for hours. A shorter pause belongs to the same incident.
	incidentQuietTime = time.Hour
	// This many requests must get through in that time to show that the provider recovered.
	recoveryMinSuccesses = 5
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
	// Provisional lists recorded events that the next scan may take back.
	Provisional []string `json:"provisional,omitempty"`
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
	// Succeeded leaves out every failure, whether or not the rules count it.
	Succeeded int64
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
	if empty, err := r.skipExpired(ctx); empty || err != nil {
		return err
	}
	for {
		done, err := r.scanDay(ctx)
		if done || err != nil {
			return err
		}
	}
}

// skipExpired moves the saved position to the first request that is left when the ones after it
// expired while CPA was not scanning, and reports whether none are left. Missing requests must
// not take recorded events back.
func (r *IncidentRecorder) skipExpired(ctx context.Context) (empty bool, err error) {
	var state incidentState
	if _, err := r.journal.LoadState(incidentStateName, &state); err != nil {
		return false, err
	}
	if state.ScannedUntil.IsZero() || state.RuleVersion != incidentRuleVersion || r.now().Sub(state.ScannedUntil) <= incidentScanLimit {
		return false, nil
	}
	first, err := r.reader.EarliestRawEvent(ctx)
	if err != nil || first.IsZero() {
		return err == nil, err
	}
	first = first.UTC().Truncate(incidentBucketWidth)
	if !first.After(state.ScannedUntil) {
		return false, nil
	}
	put, remove := r.replacedIncidents(first)
	return false, r.journal.Commit(incidentStateName, incidentState{Since: state.Since, ScannedUntil: first, RuleVersion: incidentRuleVersion}, put, remove)
}

// scanDay records what happened up to end, but saves the detector as it was incidentReplay
// before that. The next scan starts there again, so a request that is stored late or an outage
// that becomes certain late corrects what earlier scans recorded.
func (r *IncidentRecorder) scanDay(ctx context.Context) (done bool, err error) {
	if err := ctx.Err(); err != nil {
		return true, err
	}
	var state incidentState
	if _, err := r.journal.LoadState(incidentStateName, &state); err != nil {
		return true, err
	}
	until := r.now().UTC().Add(-incidentScanLag).Truncate(incidentBucketWidth)
	start := state.ScannedUntil
	rescan := start.IsZero() || state.RuleVersion != incidentRuleVersion
	if rescan {
		first, err := r.reader.EarliestRawEvent(ctx)
		if err != nil || first.IsZero() {
			return true, err
		}
		start = first.UTC().Truncate(incidentBucketWidth)
		state = incidentState{Since: start, ScannedUntil: start, RuleVersion: incidentRuleVersion}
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
	scan := incidentScan{buckets: make(map[time.Time][]backend.FailureBucket)}
	for _, bucket := range buckets {
		// Requests that CPA answered itself are stored as provider "cpa" and say nothing here.
		if at := bucket.Start.UTC(); bucket.Provider != "cpa" {
			scan.buckets[at] = append(scan.buckets[at], bucket)
		}
	}
	if scan.errors, scan.successes, err = r.reader.ProviderErrors(ctx, start, end); err != nil {
		return true, err
	}

	var put []Event
	var remove []string
	if rescan {
		put, remove = r.replacedIncidents(start)
	}
	live, err := state.clone()
	if err != nil {
		return true, err
	}
	provisional := append(state.Provisional, slices.Collect(maps.Keys(live.recorded()))...)
	found := live.advance(&scan, start, end, true)
	state.Provisional = nil
	settled := make(map[string]Event)
	if settle := end.Add(-incidentReplay); settle.After(start) {
		settled = state.advance(&scan, start, settle, false)
		state.ScannedUntil = settle
	}
	for id, event := range found {
		if _, ok := settled[id]; !ok {
			state.Provisional = append(state.Provisional, id)
		}
		if current, ok := r.journal.Get(id); rescan || !ok || !reflect.DeepEqual(current, event) {
			put = append(put, event)
		}
	}
	for _, id := range provisional {
		if _, ok := found[id]; !ok {
			remove = append(remove, id)
		}
	}
	return !end.Before(until), r.journal.Commit(incidentStateName, state, put, remove)
}

// replacedIncidents prepares a rebuild of everything after start: later events go, and the
// recorded portion of incidents that began before the remaining raw data stays. Rejected logins
// from before they became warnings are corrected, since no scan reaches them again.
func (r *IncidentRecorder) replacedIncidents(start time.Time) (kept []Event, remove []string) {
	for _, event := range r.journal.Select(func(event *Event) bool {
		return event.Origin == OriginAutomatic &&
			(event.Kind == KindNetwork || event.Kind == KindOverload || event.Kind == KindOutage ||
				event.Kind == KindAuthRejected || event.Kind == KindServiceDenied)
	}) {
		if !event.Start.Before(start) {
			remove = append(remove, event.ID)
			continue
		}
		clipped := event.Ongoing || event.End != nil && event.End.After(start)
		if clipped {
			event.Ongoing, event.End, event.Stats = false, &start, nil
		}
		corrected := event.Kind == KindAuthRejected && event.Severity != SeverityWarning
		if corrected {
			event.Severity = SeverityWarning
		}
		if clipped || corrected {
			kept = append(kept, event)
		}
	}
	return kept, remove
}

// incidentScan holds the requests of one scan and what the whole scan makes of them.
type incidentScan struct {
	buckets   map[time.Time][]backend.FailureBucket
	errors    []backend.ProviderError
	successes map[string]time.Time
	outages   []Event
}

func (state incidentState) clone() (clone incidentState, err error) {
	data, err := json.Marshal(state)
	if err == nil {
		err = json.Unmarshal(data, &clone)
	}
	return clone, err
}

// recorded lists the events that may still change.
func (state *incidentState) recorded() map[string]Event {
	events := make(map[string]Event)
	for _, track := range state.Tracks {
		if track.Pending == nil {
			events[track.Event.ID] = cloneEvent(track.Event)
		}
	}
	for _, track := range state.Outages {
		if track.Outage != nil {
			events[track.Outage.ID] = cloneEvent(*track.Outage)
		}
	}
	return events
}

// advance moves the detector from start to end and returns every event that was open or found
// on the way. The pass over the whole scan comes first and leaves its outages in the scan, and
// drops errors that CPA's own network caused, so the pass that is saved knows both.
func (state *incidentState) advance(scan *incidentScan, start, end time.Time, whole bool) map[string]Event {
	if state.Tracks == nil {
		state.Tracks = make(map[string]*incidentTrack)
	}
	if state.Outages == nil {
		state.Outages = make(map[string]*outageTrack)
	}
	events := state.recorded()
	for at := start; at.Before(end); at = at.Add(incidentBucketWidth) {
		network, _ := networkSample(at, scan.buckets[at])
		state.observe(KindNetwork, "", network, networkMinFailures, networkMinRate, events)
		state.closeIdle(at, true, events)
	}
	if whole {
		scan.errors = slices.DeleteFunc(scan.errors, func(item backend.ProviderError) bool {
			for _, issue := range events {
				if issue.Kind != KindNetwork {
					continue
				}
				issueEnd := issue.UpdatedAt
				if issue.End != nil {
					issueEnd = *issue.End
				}
				// The first and last failures can fall into a period that was not bad enough.
				if !item.At.Before(issue.Start.Add(-incidentBucketWidth)) && item.At.Before(issueEnd.Add(incidentBucketWidth)) {
					return true
				}
			}
			return false
		})
	}
	state.scanErrors(scan.errors, scan.successes, end, events)
	if whole {
		for _, event := range events {
			if event.Kind == KindOutage {
				scan.outages = append(scan.outages, event)
			}
		}
	}
	for at := start; at.Before(end); at = at.Add(incidentBucketWidth) {
		state.scanOverloads(at, scan.buckets[at], scan.outages, events)
		state.scanAccessErrors(at, scan.buckets[at], events)
		state.closeIdle(at, false, events)
	}
	return events
}

// networkSample counts failed connections, and reports whether at least half of the requests
// to every provider failed to connect. Then the network on CPA's side is to blame. With one
// provider in use there is nothing to compare, so CPA's own network errors decide.
func networkSample(at time.Time, buckets []backend.FailureBucket) (network incidentSample, down bool) {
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
	down = unreachable == providers
	if providers < 2 {
		down, connections = true, connections[1:]
	}
	network.At = at
	for _, bucket := range buckets {
		lost := bucketSample(at, bucket, connections)
		network.Attempts += lost.Attempts
		network.Succeeded += lost.Succeeded
		if !down {
			continue
		}
		network.Failed += lost.Failed
		network.Models = append(network.Models, lost.Models...)
		if lost.Failed != 0 && bucket.Provider != "" {
			network.Providers = append(network.Providers, bucket.Provider)
		}
	}
	return network, down
}

func (state *incidentState) scanOverloads(at time.Time, buckets []backend.FailureBucket, outages []Event, events map[string]Event) {
	classes := []string{"provider.overloaded", "provider.unavailable", "provider.timeout"}
	inUse := 0
	for _, bucket := range buckets {
		if bucket.Provider != "" && bucket.Attempts != 0 {
			inUse++
		}
	}
	if _, down := networkSample(at, buckets); !down {
		classes = append(classes, "provider.connection", "cpa.network")
	} else if inUse < 2 {
		classes = append(classes, "provider.connection")
	}
	for _, bucket := range buckets {
		if bucket.Provider == "" {
			continue
		}
		down := false
		for _, outage := range outages {
			if outage.Subject.Providers[0] == bucket.Provider && overlaps(outage, at, at.Add(incidentBucketWidth)) {
				down = true
				state.endOverload(bucket.Provider, outage, at, events)
			}
		}
		if down {
			continue
		}
		sample := bucketSample(at, bucket, classes)
		sample.Providers = []string{bucket.Provider}
		sample.Replayed = bucket.Failures["cached.overloaded"] + bucket.Failures["cached.other"]
		state.observe(KindOverload, bucket.Provider, sample, overloadMinFailures, overloadMinRate, events)
	}
}

// scanAccessErrors records provider.auth_rejected and provider.service_denied errors.
// A single occurrence is enough because CPA immediately cools down or disables the affected credential.
func (state *incidentState) scanAccessErrors(at time.Time, buckets []backend.FailureBucket, events map[string]Event) {
	accessKinds := []struct {
		kind     Kind
		severity Severity
		class    string
		title    string
	}{
		// A rejected login takes one credential out; the others keep serving.
		{KindAuthRejected, SeverityWarning, "provider.auth_rejected", "Authentication rejected"},
		{KindServiceDenied, SeverityCritical, "provider.service_denied", "Service denied"},
	}
	for _, bucket := range buckets {
		if bucket.Provider == "" {
			continue
		}
		for _, spec := range accessKinds {
			sample := bucketSample(at, bucket, []string{spec.class})
			sample.Providers = []string{bucket.Provider}
			state.observeImmediate(spec.kind, spec.severity, spec.title, bucket.Provider, sample, events)
		}
	}
}

func (state *incidentState) observeImmediate(kind Kind, severity Severity, title, provider string, sample incidentSample, updated map[string]Event) {
	if sample.Failed == 0 {
		return
	}
	key := string(kind) + ":" + provider
	track := state.Tracks[key]
	if track == nil {
		track = &incidentTrack{
			Event: Event{
				ID: fmt.Sprintf("%s:%d", key, sample.At.Unix()), Kind: kind, Class: ClassProvider,
				Start: sample.At, Ongoing: true, Precision: PrecisionExact, Severity: severity,
				Title: title, Origin: OriginAutomatic, Stats: make(map[string]float64),
			},
		}
		state.Tracks[key] = track
	}
	track.LastBad = sample.At
	track.addSample(sample)
	track.Event.UpdatedAt = sample.At.Add(incidentBucketWidth)
	updated[track.Event.ID] = cloneEvent(track.Event)
}

// closeIdle ends incidents that recovered or went quiet, and forgets single bad periods.
func (state *incidentState) closeIdle(at time.Time, network bool, events map[string]Event) {
	for key, track := range state.Tracks {
		if network != (key == string(KindNetwork)) {
			continue
		}
		if track.Pending != nil {
			if at.Sub(track.Pending[0].At) >= incidentWindow-incidentBucketWidth {
				delete(state.Tracks, key)
			}
			continue
		}
		quiet := at.Sub(track.LastBad)
		if track.Event.Kind == KindAuthRejected || track.Event.Kind == KindServiceDenied {
			// Access errors affect a single credential that CPA immediately disables or cools down,
			// so unrelated successes on other credentials are not recovery evidence.
			if quiet >= incidentQuietTime {
				state.closeIncident(key, track, at.Add(incidentBucketWidth), events)
			}
			continue
		}
		var succeeded int64
		for _, sample := range track.Quiet {
			succeeded += sample.Succeeded
		}
		if quiet >= incidentIdleLimit || quiet >= incidentQuietTime && succeeded >= recoveryMinSuccesses {
			state.closeIncident(key, track, at.Add(incidentBucketWidth), events)
		}
	}
}

// bucketSample counts the failures of the given classes.
func bucketSample(at time.Time, bucket backend.FailureBucket, classes []string) incidentSample {
	sample := incidentSample{At: at, Attempts: bucket.Attempts, Succeeded: bucket.Attempts}
	for class, failed := range bucket.Failures {
		if !strings.HasPrefix(class, "cached.") {
			sample.Succeeded -= failed
		}
	}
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
	if !bad {
		// End at the last bad bucket. Only include later samples in the
		// incident's totals if another bad bucket extends its range.
		if sample.Attempts != 0 {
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
	track.Event.UpdatedAt = sample.At.Add(incidentBucketWidth)
	updated[track.Event.ID] = cloneEvent(track.Event)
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
