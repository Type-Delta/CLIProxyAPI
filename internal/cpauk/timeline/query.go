package timeline

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/MoeForge/moego/base64"
	"github.com/MoeForge/moego/json"
)

type Query struct {
	Start, End             time.Time
	HideCredentialIdentity bool
	filters                url.Values
	q                      string
	ascending              bool
	limit                  int
	cursor                 pageCursor
}

type pageCursor struct {
	Start     time.Time `json:"s"`
	ID        string    `json:"i"`
	Ascending bool      `json:"a"`
}

type Page struct {
	Events     []Event `json:"events"`
	NextCursor string  `json:"next_cursor"`
	Total      int     `json:"total"`
	Revision   string  `json:"revision"`
}

type Index struct {
	Revision    string     `json:"revision"`
	GeneratedAt time.Time  `json:"generated_at"`
	First       *time.Time `json:"first"`
	Last        *time.Time `json:"last"`
	Classes     []Class    `json:"classes"`
	Kinds       []KindInfo `json:"kinds"`
	Coverage    []Coverage `json:"coverage"`
	Total       int        `json:"total"`
	Marks       Marks      `json:"marks"`
	// Providers and Models name every subject on record, whatever the filters.
	Providers []string `json:"providers"`
	Models    []string `json:"models"`
}

type Marks struct {
	ID       []string `json:"id"`
	Start    []int64  `json:"start_ms"`
	End      []int64  `json:"end_ms"`
	Kind     []int    `json:"kind"`
	Severity []int    `json:"severity"`
	// DateOnly events have PrecisionDay.
	DateOnly []bool `json:"date_only"`
}

func ParseQuery(raw url.Values, index bool) (Query, error) {
	query := Query{limit: 100, filters: make(url.Values)}
	for name, values := range raw {
		switch name {
		case "class", "kind", "severity", "origin", "provider", "model":
			for _, value := range values {
				if !validFilter(name, value) {
					return Query{}, fmt.Errorf("invalid %s filter", name)
				}
			}
			query.filters[name] = values
		case "start", "end", "q":
			if len(values) != 1 {
				return Query{}, fmt.Errorf("expected one %s", name)
			}
		case "order", "cursor", "limit":
			if index || len(values) != 1 || values[0] == "" {
				return Query{}, fmt.Errorf("invalid %s parameter", name)
			}
		default:
			return Query{}, errors.New("unknown timeline query parameter")
		}
	}
	query.q = strings.ToLower(raw.Get("q"))
	for _, bound := range []struct {
		name   string
		target *time.Time
	}{{"start", &query.Start}, {"end", &query.End}} {
		if raw.Has(bound.name) {
			date, err := time.Parse(time.RFC3339, raw.Get(bound.name))
			if err != nil {
				return Query{}, fmt.Errorf("invalid %s timestamp", bound.name)
			}
			*bound.target = date.UTC()
		}
	}
	if !query.End.IsZero() && query.End.Before(query.Start) {
		return Query{}, errors.New("end precedes start")
	}
	switch raw.Get("order") {
	case "asc":
		query.ascending = true
	case "desc", "":
	default:
		return Query{}, errors.New("order must be asc or desc")
	}
	if raw.Has("limit") {
		limit, err := strconv.Atoi(raw.Get("limit"))
		if err != nil || limit < 1 || limit > 500 {
			return Query{}, errors.New("limit must be between 1 and 500")
		}
		query.limit = limit
	}
	if token := raw.Get("cursor"); token != "" {
		if len(token) > 2048 {
			return Query{}, errors.New("invalid timeline cursor")
		}
		data, err := base64.RawURLEncoding.DecodeString(token)
		if err != nil || json.Unmarshal(data, &query.cursor) != nil || query.cursor.ID == "" ||
			query.cursor.Start.IsZero() || query.cursor.Ascending != query.ascending {
			return Query{}, errors.New("invalid timeline cursor")
		}
	}
	return query, nil
}

func validFilter(name, value string) bool {
	switch name {
	case "class":
		return slices.Contains(classes, Class(value))
	case "kind":
		_, ok := kindInfo(Kind(value))
		return ok
	case "severity":
		return validSeverity(Severity(value))
	case "origin":
		return value == string(OriginAutomatic) || value == string(OriginManual) || value == string(OriginPublished)
	default:
		return strings.TrimSpace(value) != ""
	}
}

func validSeverity(value Severity) bool {
	return value == SeverityInfo || value == SeverityWarning || value == SeverityCritical
}

func (q Query) matches(e *Event, storeID bool) bool {
	// The index gives whole milliseconds, so an event has to be inside a range that ends at the
	// time the index gave for it.
	if !q.End.IsZero() && e.Start.UnixMilli() > q.End.UnixMilli() {
		return false
	}
	if !q.Start.IsZero() && !e.Ongoing {
		end := e.Start
		if e.End != nil {
			end = *e.End
		}
		if end.UnixMilli() < q.Start.UnixMilli() {
			return false
		}
	}
	for name, values := range q.filters {
		matches := false
		switch name {
		case "class":
			matches = slices.Contains(values, string(e.Class))
		case "kind":
			matches = slices.Contains(values, string(e.Kind))
		case "severity":
			matches = slices.Contains(values, string(e.Severity))
		case "origin":
			matches = slices.Contains(values, string(e.Origin))
		case "provider":
			matches = slices.ContainsFunc(e.Subject.Providers, func(provider string) bool { return slices.Contains(values, provider) })
		case "model":
			matches = slices.ContainsFunc(e.Subject.Models, func(model string) bool {
				// Requests can carry either spelling, as in claude-x-5-6 and claude-x-5.6.
				return slices.ContainsFunc(values, func(value string) bool { return normalizedModelID(value) == normalizedModelID(model) })
			})
		}
		if !matches {
			return false
		}
	}
	if q.q == "" {
		return true
	}
	contains := func(value string) bool { return strings.Contains(strings.ToLower(value), q.q) }
	return contains(e.Title) || contains(e.Details) || contains(string(e.Kind)) ||
		contains(e.Subject.RunID) || storeID && (contains(e.Subject.CredentialID) || contains(e.Subject.CredentialLabel)) ||
		slices.ContainsFunc(e.Subject.Providers, contains) || slices.ContainsFunc(e.Subject.Models, contains) ||
		slices.ContainsFunc(e.Changes, func(change Change) bool {
			return contains(change.Field) || contains(change.Before) || contains(change.After)
		})
}

func (s *Service) List(ctx context.Context, q Query) Page {
	data := s.merged(ctx)
	limit := q.limit
	if limit == 0 {
		limit = 100
	}
	page := Page{Events: make([]Event, 0, min(limit, len(data.events))), Revision: data.revision}
	cursor := Event{Start: q.cursor.Start, ID: q.cursor.ID}
	storeID := s.options.StoreCredentialID() && !q.HideCredentialIdentity
	for i := range data.events {
		offset := i
		if !q.ascending {
			offset = len(data.events) - 1 - i
		}
		event := &data.events[offset]
		if !q.matches(event, storeID) {
			continue
		}
		page.Total++
		if cursor.ID != "" {
			order := compareEvents(*event, cursor)
			if q.ascending && order <= 0 || !q.ascending && order >= 0 {
				continue
			}
		}
		if len(page.Events) < limit {
			visible := cloneEvent(*event)
			if !storeID {
				visible.Subject.CredentialID, visible.Subject.CredentialLabel = "", ""
			}
			page.Events = append(page.Events, visible)
		} else if page.NextCursor == "" {
			last := page.Events[len(page.Events)-1]
			token, _ := json.Marshal(pageCursor{Start: last.Start, ID: last.ID, Ascending: q.ascending})
			page.NextCursor = base64.RawURLEncoding.EncodeToString(token)
		}
	}
	return page
}

func (s *Service) Index(ctx context.Context, q Query) Index {
	data := s.merged(ctx)
	coverage := slices.Clone(data.coverage)
	for i := range coverage {
		if coverage[i].Since != nil {
			since := *coverage[i].Since
			coverage[i].Since = &since
		}
	}
	if coverage == nil {
		coverage = []Coverage{}
	}
	out := Index{
		Revision: data.revision, GeneratedAt: data.generated, Classes: slices.Clone(classes),
		Kinds: slices.Clone(kinds), Coverage: coverage,
		Marks: Marks{ID: []string{}, Start: []int64{}, End: []int64{}, Kind: []int{}, Severity: []int{}, DateOnly: []bool{}},
	}
	storeID := s.options.StoreCredentialID() && !q.HideCredentialIdentity
	providers, models := make(map[string]struct{}), make(map[string]struct{})
	for i := range data.events {
		event := &data.events[i]
		for _, name := range event.Subject.Providers {
			providers[name] = struct{}{}
		}
		for _, name := range event.Subject.Models {
			models[name] = struct{}{}
		}
		kind := slices.IndexFunc(kinds, func(info KindInfo) bool { return info.Kind == event.Kind })
		if kind < 0 || !q.matches(event, storeID) {
			continue
		}
		end := int64(0)
		if event.Ongoing {
			end = -1
		} else if event.End != nil {
			end = event.End.UnixMilli()
		}
		severity := 0
		switch event.Severity {
		case SeverityWarning:
			severity = 1
		case SeverityCritical:
			severity = 2
		}
		date := event.Start
		if out.First == nil {
			out.First = &date
		}
		out.Last = &date
		out.Marks.ID = append(out.Marks.ID, event.ID)
		out.Marks.Start = append(out.Marks.Start, event.Start.UnixMilli())
		out.Marks.End = append(out.Marks.End, end)
		out.Marks.Kind = append(out.Marks.Kind, kind)
		out.Marks.Severity = append(out.Marks.Severity, severity)
		out.Marks.DateOnly = append(out.Marks.DateOnly, event.Precision == PrecisionDay)
	}
	out.Providers = slices.AppendSeq([]string{}, maps.Keys(providers))
	out.Models = slices.AppendSeq([]string{}, maps.Keys(models))
	slices.Sort(out.Providers)
	slices.Sort(out.Models)
	out.Total = len(out.Marks.ID)
	return out
}
