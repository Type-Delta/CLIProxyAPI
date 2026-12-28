package timeline

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/backend"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/model"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	log "github.com/sirupsen/logrus"
)

const (
	marketStateName = "market"
	// Wait through two regular registry refresh intervals before calling a model removed.
	catalogRemovalDelay = 6 * time.Hour
	// catalogFetchRetry spaces attempts at the first download, which often starts before analytics does.
	catalogFetchRetry = 5 * time.Minute
)

// errCatalogPending asks for another run soon, because the catalogs load after startup.
var errCatalogPending = errors.New("model catalogs are not loaded yet")

var modelsDevLink = Link{Label: "models.dev", URL: "https://models.dev/"}

type ModelReleaseReader interface {
	// ModelReleases returns the last downloaded catalog, or a zero time when there is none.
	ModelReleases() ([]backend.ModelRelease, time.Time)
	FetchModelReleases(context.Context) error
}

type MarketRecorder struct {
	journal Journal
	reader  ModelReleaseReader
	now     func() time.Time
	catalog func() ([]registry.StaticCatalogModel, bool)
	liveIDs func() []string

	mu        sync.Mutex
	fetchedAt time.Time
}

func NewMarketRecorder(journal Journal, reader ModelReleaseReader, now func() time.Time) *MarketRecorder {
	if now == nil {
		now = time.Now
	}
	return &MarketRecorder{journal: journal, reader: reader, now: now, catalog: registry.StaticCatalogSnapshot,
		liveIDs: registry.GetGlobalRegistry().RegisteredModelIDs,
	}
}

type marketState struct {
	MarketSince  time.Time               `json:"market_since"`
	CatalogSince time.Time               `json:"catalog_since"`
	LaunchIDs    map[string]string       `json:"launch_ids"`
	Models       map[string]marketModel  `json:"models"`
	Catalog      map[string]catalogModel `json:"catalog"`
	Write        []Event                 `json:"write,omitempty"`
	Remove       []string                `json:"remove,omitempty"`
}

type marketModel struct {
	Vendor, Model, Date, Status, Price string
}

type catalogModel struct {
	ID, Vendor string
	Routes     map[string]catalogFields
	Missing    time.Time
}

type catalogFields struct {
	Context, Output, Thinking, Input string
}

// Coverage reports a source as available once a catalog has been read. The saved events stay
// valid between downloads and after a restart, so a missing download is not a gap.
func (r *MarketRecorder) Coverage(context.Context) []Coverage {
	var state marketState
	_, err := r.journal.LoadState(marketStateName, &state)
	coverage := []Coverage{
		{Source: marketStateName, Available: err == nil && !state.MarketSince.IsZero()},
		{Source: "catalog", Available: err == nil && !state.CatalogSince.IsZero()},
	}
	if !state.MarketSince.IsZero() {
		coverage[0].Since = &state.MarketSince
	}
	if !state.CatalogSince.IsZero() {
		coverage[1].Since = &state.CatalogSince
	}
	return coverage
}

func (r *MarketRecorder) Run(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}

	var state marketState
	if _, err := r.journal.LoadState(marketStateName, &state); err != nil {
		return err
	}
	if err := r.applyMarketChanges(&state); err != nil {
		return err
	}
	var releases []backend.ModelRelease
	var refreshed time.Time
	if r.reader != nil {
		releases, refreshed = r.reader.ModelReleases()
		if refreshed.IsZero() && state.MarketSince.IsZero() && r.now().Sub(r.fetchedAt) >= catalogFetchRetry {
			r.fetchedAt = r.now()
			if err := r.reader.FetchModelReleases(ctx); err != nil {
				log.WithError(err).Debug("timeline could not download the model catalog")
			}
			releases, refreshed = r.reader.ModelReleases()
		}
	}
	static, ready := r.catalog()
	dirty := false
	if !refreshed.IsZero() {
		dirty = state.observeMarket(static, r.liveIDs(), releases, refreshed.UTC())
	}
	if ready {
		dirty = state.observeCatalog(static, r.now().UTC()) || dirty
	}
	if dirty {
		if err := r.saveMarketChanges(&state); err != nil {
			return err
		}
	}
	if refreshed.IsZero() || !ready {
		return errCatalogPending
	}
	return nil
}

func (r *MarketRecorder) saveMarketChanges(state *marketState) error {
	// Persist the observed changes first so a retry uses the same event IDs
	// and timestamps even if publishing or clearing the pending changes fails.
	if err := r.journal.SaveState(marketStateName, *state); err != nil {
		return err
	}
	return r.applyMarketChanges(state)
}

func (r *MarketRecorder) applyMarketChanges(state *marketState) error {
	if len(state.Write) == 0 && len(state.Remove) == 0 {
		return nil
	}
	if len(state.Write) != 0 {
		if err := r.journal.Put(state.Write...); err != nil {
			return err
		}
	}
	if len(state.Remove) != 0 {
		if err := r.journal.Remove(state.Remove...); err != nil {
			return err
		}
	}
	state.Write, state.Remove = nil, nil
	return r.journal.SaveState(marketStateName, *state)
}

// Preserve exact dated variants when models.dev has them. Only fall back to
// matching without dates when there is no exact model ID.
func (s *marketState) observeMarket(static []registry.StaticCatalogModel, liveIDs []string, releases []backend.ModelRelease, at time.Time) bool {
	// CPA can know one model as both claude-x-5-6 and claude-x-5.6. Keep the dashed one, as
	// vendors spell it, unless only the other exists.
	spelling := make(map[string]string)
	know := func(id string) {
		id = bareModelID(id)
		// Aliases such as gemini-flash-latest move between models and have no launch.
		if strings.HasSuffix(id, "-latest") {
			return
		}
		key := normalizedModelID(id)
		if seen, ok := spelling[key]; !ok || seen != key && (id == key || id < seen) {
			spelling[key] = id
		}
	}
	for _, entry := range static {
		know(entry.ID)
	}
	for _, id := range liveIDs {
		know(id)
	}
	known := make(map[string]bool, len(spelling))
	for _, id := range spelling {
		known[id] = true
	}
	exact, family := make(map[string][]backend.ModelRelease), make(map[string][]backend.ModelRelease)
	for _, release := range releases {
		id := normalizedModelID(release.Model)
		exact[id] = append(exact[id], release)
		bare := undatedModelID(id)
		family[bare] = append(family[bare], release)
	}

	previous := maps.Clone(s.Models)
	if s.Models == nil {
		s.Models = make(map[string]marketModel)
	}
	dirty := s.MarketSince.IsZero()
	if dirty {
		s.MarketSince = at
	}
	for _, id := range slices.Sorted(maps.Keys(known)) {
		candidates := exact[normalizedModelID(id)]
		if len(candidates) == 0 {
			base := undatedModelID(normalizedModelID(id))
			candidates = exact[base]
			if len(candidates) == 0 {
				candidates = family[base]
				// Keep an ambiguous set of dated variants from assigning an
				// arbitrary launch date to an undated alias.
				if len(candidates) != 1 {
					continue
				}
			}
		}
		seenVendor := make(map[string]bool)
		for _, release := range candidates {
			if seenVendor[release.Vendor] {
				continue
			}
			seenVendor[release.Vendor] = true
			key := release.Vendor + ":" + id
			old, seen := s.Models[key]
			next := marketModel{Vendor: release.Vendor, Model: id, Date: old.Date, Status: strings.ToLower(release.Status), Price: old.Price}
			if date, err := time.Parse(time.DateOnly, release.ReleaseDate); err == nil {
				next.Date = date.Format(time.DateOnly)
			}
			if release.HasTokenPrices {
				next.Price = tokenPrice(release.InputPerMillion) + " / " + tokenPrice(release.OutputPerMillion)
			}
			if next == old {
				continue
			}
			dirty = true
			s.Models[key] = next
			if seen && old.Status != "deprecated" && next.Status == "deprecated" {
				s.Write = append(s.Write, marketObservation(KindModelRetired, next, at, "Model marked deprecated", nil))
			}
			if old.Price != "" && old.Price != next.Price {
				change := Change{Field: "input / output USD per million tokens", Before: old.Price, After: next.Price}
				s.Write = append(s.Write, marketObservation(KindPriceChanged, next, at, "Published token prices changed", []Change{change}))
			}
		}
	}
	if dirty {
		s.updateLaunches(previous, at)
	}
	return dirty
}

func (s *marketState) updateLaunches(previous map[string]marketModel, at time.Time) {
	before, after := modelLaunchGroups(previous), modelLaunchGroups(s.Models)
	if s.LaunchIDs == nil {
		s.LaunchIDs = make(map[string]string)
	}
	used := make(map[string]bool)
	moved := make(map[string]string)
	for key, event := range before {
		id := s.LaunchIDs[key]
		if id == "" {
			id = key
		}
		if _, remains := after[key]; remains {
			s.LaunchIDs[key] = id
			used[id] = true
			continue
		}
		for _, model := range event.Subject.Models {
			moved[event.Subject.Providers[0]+":"+model] = id
		}
		delete(s.LaunchIDs, key)
	}
	for _, key := range slices.Sorted(maps.Keys(after)) {
		event := after[key]
		id := s.LaunchIDs[key]
		if id == "" {
			for _, model := range event.Subject.Models {
				prior := moved[event.Subject.Providers[0]+":"+model]
				if prior != "" && !used[prior] {
					id = prior
					break
				}
			}
			if id == "" {
				id = key
				if used[id] {
					id += ":" + strconv.FormatInt(at.UnixNano(), 10)
				}
			}
			s.LaunchIDs[key] = id
			used[id] = true
		}
		event.ID = id
		if !slices.Equal(event.Subject.Models, before[key].Subject.Models) {
			s.Write = append(s.Write, event)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(moved)) {
		eventID := moved[id]
		if !used[eventID] {
			s.Remove = append(s.Remove, eventID)
			used[eventID] = true
		}
	}
}

func modelLaunchGroups(models map[string]marketModel) map[string]Event {
	result := make(map[string]Event)
	for _, entry := range models {
		at, err := time.Parse(time.DateOnly, entry.Date)
		if err != nil {
			continue
		}
		id := string(KindModelLaunched) + ":" + entry.Vendor + ":" + entry.Date
		event, exists := result[id]
		if !exists {
			event = Event{ID: id, Class: ClassMarket, Kind: KindModelLaunched, Start: at,
				Precision: PrecisionDay, Origin: OriginAutomatic, Severity: SeverityInfo, Title: "Model launch",
				Subject: Subject{Providers: []string{entry.Vendor}}, Links: []Link{modelsDevLink}}
		}
		event.Subject.Models = append(event.Subject.Models, entry.Model)
		result[id] = event
	}
	for _, event := range result {
		slices.Sort(event.Subject.Models)
	}
	return result
}

func marketObservation(kind Kind, model marketModel, at time.Time, title string, changes []Change) Event {
	return Event{ID: string(kind) + ":" + model.Vendor + ":" + model.Model + ":" + strconv.FormatInt(at.UnixNano(), 10),
		Class: ClassMarket, Kind: kind, Start: at, Precision: PrecisionNoticed, Origin: OriginAutomatic, Severity: SeverityInfo,
		Title: title, Subject: Subject{Providers: []string{model.Vendor}, Models: []string{model.Model}},
		Changes: changes, Links: []Link{modelsDevLink}}
}

func bareModelID(id string) string {
	_, name, ok := strings.Cut(strings.TrimSpace(id), "/")
	if ok {
		return name
	}
	return strings.TrimSpace(id)
}

func normalizedModelID(id string) string {
	return strings.ReplaceAll(strings.ToLower(bareModelID(id)), ".", "-")
}

func undatedModelID(id string) string {
	for _, layout := range []string{time.DateOnly, "20060102", "2006-01"} {
		separator := len(id) - len(layout) - 1
		if separator > 0 && id[separator] == '-' {
			if parsed, err := time.Parse(layout, id[separator+1:]); err == nil && parsed.Year() >= 2000 {
				return id[:separator]
			}
		}
	}
	return id
}

func tokenPrice(price model.NanoUSD) string {
	value := price.String()
	if whole, fraction, ok := strings.Cut(value, "."); ok {
		return "$" + whole + "." + fraction + strings.Repeat("0", max(0, 2-len(fraction)))
	}
	return "$" + value + ".00"
}

func (s *marketState) observeCatalog(static []registry.StaticCatalogModel, at time.Time) bool {
	next := make(map[string]catalogModel)
	for _, entry := range static {
		vendor := entry.Vendor
		if vendor == "" {
			vendor = entry.Provider
		}
		id := bareModelID(entry.ID)
		key := vendor + ":" + id
		model := next[key]
		if model.Routes == nil {
			model = catalogModel{ID: id, Vendor: vendor, Routes: make(map[string]catalogFields)}
		}
		model.Routes[entry.Provider] = catalogFields{
			Context: strconv.Itoa(entry.ContextLength), Output: strconv.Itoa(entry.MaxOutputTokens),
			Thinking: strings.Join(entry.ThinkingLevels, ", "),
			Input:    strings.Join(orderedStrings(slices.Clone(entry.InputModalities)), ", "),
		}
		next[key] = model
	}

	if s.CatalogSince.IsZero() {
		s.Catalog, s.CatalogSince = next, at
		return true
	}

	groups := make(map[string]Event)
	add := func(kind Kind, model catalogModel, routes []string, changes []Change) {
		title := map[Kind]string{KindModelAdded: "Model added to CPA catalog", KindModelRemoved: "Model removed from CPA catalog", KindModelUpdated: "CPA model catalog updated"}[kind]
		key := string(kind) + ":" + model.Vendor
		event, exists := groups[key]
		if !exists {
			event = Event{ID: key + ":" + strconv.FormatInt(at.UnixNano(), 10), Class: ClassMarket,
				Kind: kind, Start: at, Precision: PrecisionNoticed, Severity: SeverityInfo, Origin: OriginAutomatic, Title: title}
		}
		event.Subject.Models = append(event.Subject.Models, model.ID)
		event.Subject.Providers = append(event.Subject.Providers, routes...)
		event.Changes = append(event.Changes, changes...)
		groups[key] = event
	}

	for _, key := range slices.Sorted(maps.Keys(next)) {
		current := next[key]
		old, known := s.Catalog[key]
		providers := slices.Sorted(maps.Keys(current.Routes))
		if !known {
			add(KindModelAdded, current, providers, []Change{{Field: "model", After: current.ID}})
			continue
		}
		if changes := catalogDifferences(old, current); len(changes) != 0 {
			providers = orderedStrings(append(providers, slices.Collect(maps.Keys(old.Routes))...))
			add(KindModelUpdated, current, providers, changes)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(s.Catalog)) {
		if _, present := next[key]; present {
			continue
		}
		old := s.Catalog[key]
		if old.Missing.IsZero() {
			old.Missing = at
		}
		if at.Sub(old.Missing) >= catalogRemovalDelay {
			add(KindModelRemoved, old, slices.Sorted(maps.Keys(old.Routes)), []Change{{Field: "model", Before: old.ID}})
			continue
		}
		next[key] = old
	}

	dirty := !reflect.DeepEqual(s.Catalog, next)
	s.Catalog = next
	for _, key := range slices.Sorted(maps.Keys(groups)) {
		event := groups[key]
		event.Subject.Models = orderedStrings(event.Subject.Models)
		event.Subject.Providers = orderedStrings(event.Subject.Providers)
		s.Write = append(s.Write, event)
	}
	return dirty
}

func catalogDifferences(old, current catalogModel) []Change {
	var changes []Change
	oldProviders := slices.Sorted(maps.Keys(old.Routes))
	newProviders := slices.Sorted(maps.Keys(current.Routes))
	if !slices.Equal(oldProviders, newProviders) {
		changes = append(changes, Change{Field: current.ID + " providers", Before: strings.Join(oldProviders, ", "), After: strings.Join(newProviders, ", ")})
	}
	for _, provider := range newProviders {
		before, existed := old.Routes[provider]
		if !existed {
			continue
		}
		after := current.Routes[provider]
		for _, field := range []Change{
			{Field: "context length", Before: before.Context, After: after.Context},
			{Field: "max output tokens", Before: before.Output, After: after.Output},
			{Field: "thinking levels", Before: before.Thinking, After: after.Thinking},
			{Field: "input modalities", Before: before.Input, After: after.Input},
		} {
			if field.Before != field.After {
				field.Field = current.ID + " (" + provider + ") " + field.Field
				changes = append(changes, field)
			}
		}
	}
	return changes
}
