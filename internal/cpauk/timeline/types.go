// Package timeline keeps a dated record of what happened around CPA: model launches,
// benchmark runs, provider outages and changes to CPA itself. It records only what no
// other store holds and reads the rest from its owner when asked.
package timeline

import (
	"context"
	"slices"
	"time"
)

// Class groups kinds of events. Classes are fixed in code.
type Class string

const (
	ClassMarket    Class = "market"
	ClassBenchmark Class = "benchmark"
	ClassProvider  Class = "provider"
	ClassCPA       Class = "cpa"
	ClassOther     Class = "other"
)

// Kind says what happened within a class. The class is the part before the dot.
type Kind string

const (
	// KindModelLaunched is dated by the vendor's release date, not by CPA.
	KindModelLaunched Kind = "market.model_launched"
	// KindModelAdded and KindModelRemoved report CPA's own model catalog.
	KindModelAdded   Kind = "market.model_added"
	KindModelRemoved Kind = "market.model_removed"
	KindModelUpdated Kind = "market.model_updated"
	KindModelRetired Kind = "market.model_retired"
	KindPriceChanged Kind = "market.price_changed"

	KindBenchmarkRun     Kind = "benchmark.run"
	KindBenchmarkConfig  Kind = "benchmark.config_changed"
	KindBenchmarkSuite   Kind = "benchmark.suite_changed"
	KindBenchmarkResult  Kind = "benchmark.published_result"
	KindBenchmarkRelease Kind = "benchmark.published_suite"

	KindOutage        Kind = "provider.outage"
	KindOverload      Kind = "provider.overload"
	KindAuthRejected  Kind = "provider.auth_rejected"
	KindServiceDenied Kind = "provider.service_denied"
	KindLimitsChanged Kind = "provider.limits_changed"

	KindRestarted          Kind = "cpa.restarted"
	KindUpdated            Kind = "cpa.updated"
	KindUncleanStop        Kind = "cpa.unclean_stop"
	KindConfigChanged      Kind = "cpa.config_changed"
	KindCredentialAdded    Kind = "cpa.credential_added"
	KindCredentialRemoved  Kind = "cpa.credential_removed"
	KindCredentialDisabled Kind = "cpa.credential_disabled"
	KindCredentialEnabled  Kind = "cpa.credential_enabled"
	KindError              Kind = "cpa.error"
	KindNetwork            Kind = "cpa.network_issue"

	KindNote Kind = "other.note"
)

// KindInfo describes one kind to clients.
type KindInfo struct {
	Kind  Kind  `json:"kind"`
	Class Class `json:"class"`
	// Manual kinds can be added by an administrator.
	Manual bool `json:"manual"`
}

var classes = []Class{ClassMarket, ClassBenchmark, ClassProvider, ClassCPA, ClassOther}

// kinds lists every kind in display order.
var kinds = []KindInfo{
	{KindModelLaunched, ClassMarket, true}, {KindModelUpdated, ClassMarket, true}, {KindModelRetired, ClassMarket, true},
	{KindPriceChanged, ClassMarket, true}, {KindModelAdded, ClassMarket, false}, {KindModelRemoved, ClassMarket, false},
	{KindBenchmarkRun, ClassBenchmark, false}, {KindBenchmarkConfig, ClassBenchmark, false}, {KindBenchmarkSuite, ClassBenchmark, false},
	{KindBenchmarkResult, ClassBenchmark, true}, {KindBenchmarkRelease, ClassBenchmark, true},
	{KindOutage, ClassProvider, true}, {KindOverload, ClassProvider, true}, {KindAuthRejected, ClassProvider, false}, {KindServiceDenied, ClassProvider, false}, {KindLimitsChanged, ClassProvider, true},
	{KindConfigChanged, ClassCPA, true}, {KindUpdated, ClassCPA, false}, {KindRestarted, ClassCPA, false}, {KindUncleanStop, ClassCPA, false},
	{KindCredentialAdded, ClassCPA, false}, {KindCredentialRemoved, ClassCPA, false}, {KindCredentialDisabled, ClassCPA, false},
	{KindCredentialEnabled, ClassCPA, false}, {KindError, ClassCPA, true}, {KindNetwork, ClassCPA, true},
	{KindNote, ClassOther, true},
}

func kindInfo(kind Kind) (KindInfo, bool) {
	index := slices.IndexFunc(kinds, func(info KindInfo) bool { return info.Kind == kind })
	if index < 0 {
		return KindInfo{}, false
	}
	return kinds[index], true
}

type Severity string

const (
	SeverityInfo     Severity = "info"
	SeverityWarning  Severity = "warning"
	SeverityCritical Severity = "critical"
)

// Origin says who recorded the event. Only manual events can be edited or deleted.
type Origin string

const (
	OriginAutomatic Origin = "automatic"
	OriginManual    Origin = "manual"
	// OriginPublished events come from a list shipped with CPA; each has a source link.
	OriginPublished Origin = "published"
)

// Precision says how exact Start is.
type Precision string

const (
	PrecisionExact Precision = "exact"
	// PrecisionDay events are known only by their UTC date; Start is midnight UTC.
	PrecisionDay Precision = "day"
	// PrecisionNoticed events happened at an unknown time before Start, such as
	// a change made while CPA was stopped.
	PrecisionNoticed Precision = "noticed"
)

// Subject says what the event is about, so charts can show only what concerns them.
type Subject struct {
	Providers []string `json:"providers,omitempty"`
	// Models are the IDs clients request, without provider prefixes.
	Models          []string `json:"models,omitempty"`
	CredentialID    string   `json:"credential_id,omitempty"`
	CredentialLabel string   `json:"credential_label,omitempty"`
	// RunID is the benchmark set the event belongs to.
	RunID string `json:"run_id,omitempty"`
}

type Link struct {
	Label string `json:"label"`
	URL   string `json:"url"`
}

// Change is one item that differs. Before and After are set only for values that are
// safe to show, such as a task count or a price; config changes leave them empty.
type Change struct {
	Field  string `json:"field"`
	Before string `json:"before,omitempty"`
	After  string `json:"after,omitempty"`
}

// Event is one thing that happened, at a point in time or over a range.
type Event struct {
	ID    string `json:"id"`
	Class Class  `json:"class"`
	Kind  Kind   `json:"kind"`
	// Start and End are UTC. End is nil for a point in time.
	Start time.Time  `json:"start"`
	End   *time.Time `json:"end"`
	// Ongoing marks a range that has not ended. End is nil then.
	Ongoing   bool      `json:"ongoing"`
	Precision Precision `json:"precision"`
	Severity  Severity  `json:"severity"`
	// Title is written by the author for manual and published events. Automatic events
	// carry a plain English title; clients should build a translated one from the kind.
	Title   string   `json:"title"`
	Details string   `json:"details,omitempty"`
	Origin  Origin   `json:"origin"`
	Subject Subject  `json:"subject"`
	Changes []Change `json:"changes,omitempty"`
	Links   []Link   `json:"links,omitempty"`
	// Stats holds counts that belong to the kind, such as failed and total requests.
	Stats     map[string]float64 `json:"stats,omitempty"`
	UpdatedAt time.Time          `json:"updated_at,omitzero"`
}

// Coverage says since when a source has recorded, so an empty stretch before that is not
// mistaken for a quiet one.
type Coverage struct {
	// Source is one of: market, catalog, published, benchmarks, incidents, lifecycle, config, credentials.
	Source string `json:"source"`
	// Since is nil when the source holds nothing yet.
	Since *time.Time `json:"since"`
	// Available is false while the source cannot be read, such as ClickHouse being down.
	Available bool `json:"available"`
}

// Source supplies events that another store owns. Events are read on demand, never copied.
type Source interface {
	Events(ctx context.Context) ([]Event, error)
	Coverage(ctx context.Context) Coverage
}

// Journal is where recorders keep events no other store holds. It is safe for concurrent use.
type Journal interface {
	// Put inserts events or replaces automatic ones with the same ID, in one write.
	Put(events ...Event) error
	// Get returns a copy.
	Get(id string) (Event, bool)
	// Select returns copies of matching events, oldest first.
	Select(match func(*Event) bool) []Event
	// Remove deletes automatic events by ID.
	Remove(ids ...string) error
	// LoadState and SaveState keep a recorder's own progress next to its events, by name.
	LoadState(name string, out any) (bool, error)
	SaveState(name string, value any) error
	// Commit removes and puts events and saves the state in one write.
	Commit(name string, value any, put []Event, remove []string) error
}
