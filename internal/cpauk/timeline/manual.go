package timeline

import (
	"context"
	"crypto/rand"
	"errors"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/MoeForge/moego/json"
)

type ManualEvent struct {
	Kind      Kind       `json:"kind"`
	Start     time.Time  `json:"start"`
	End       *time.Time `json:"end"`
	Ongoing   bool       `json:"ongoing"`
	Precision Precision  `json:"precision"`
	Severity  Severity   `json:"severity"`
	Title     string     `json:"title"`
	Details   string     `json:"details"`
	Subject   struct {
		Providers []string `json:"providers"`
		Models    []string `json:"models"`
	} `json:"subject"`
	Links []Link `json:"links"`
}

var ErrValidation = errors.New("invalid timeline event")

// maxManualBytes bounds one stored event: names and links have no limit of their own, and every
// write saves the whole journal.
const maxManualBytes = 32 << 10

func (s *Service) SaveManual(ctx context.Context, id string, input ManualEvent) (Event, error) {
	if !s.Enabled() {
		return Event{}, ErrDisabled
	}
	now := s.now()
	info, known := kindInfo(input.Kind)
	title := strings.TrimSpace(input.Title)
	if !known || !info.Manual || title == "" || utf8.RuneCountInString(input.Title) > 200 ||
		utf8.RuneCountInString(input.Details) > 4000 || !validSeverity(input.Severity) ||
		(input.Precision != PrecisionExact && input.Precision != PrecisionDay) ||
		input.Start.IsZero() || input.Start.After(now.AddDate(1, 0, 0)) ||
		(input.End != nil && (input.Ongoing || input.End.Before(input.Start))) || len(input.Links) > 10 {
		return Event{}, ErrValidation
	}
	for _, link := range input.Links {
		parsed, err := url.Parse(link.URL)
		if err != nil || parsed.Hostname() == "" ||
			(!strings.EqualFold(parsed.Scheme, "http") && !strings.EqualFold(parsed.Scheme, "https")) {
			return Event{}, ErrValidation
		}
	}
	start := input.Start.UTC()
	if input.Precision == PrecisionDay {
		start = start.Truncate(24 * time.Hour)
	}
	var end *time.Time
	if input.End != nil {
		utc := input.End.UTC()
		end = &utc
	}
	var replace []string
	if id == "" {
		id = rand.Text()
	} else {
		if err := s.checkManual(ctx, id); err != nil {
			return Event{}, err
		}
		replace = []string{id}
	}
	event := Event{
		ID: id, Class: info.Class, Kind: input.Kind, Start: start, End: end, Ongoing: input.Ongoing,
		Precision: input.Precision, Severity: input.Severity, Title: title, Details: input.Details,
		Origin: OriginManual, Subject: Subject{Providers: input.Subject.Providers, Models: input.Subject.Models},
		Links: input.Links, UpdatedAt: now,
	}
	if data, err := json.Marshal(event); err != nil || len(data) > maxManualBytes {
		return Event{}, ErrValidation
	}
	if err := s.journal.update([]Event{event}, replace, true, "", nil); err != nil {
		return Event{}, err
	}
	return event, nil
}

func (s *Service) DeleteManual(ctx context.Context, id string) error {
	if !s.Enabled() {
		return ErrDisabled
	}
	if err := s.checkManual(ctx, id); err != nil {
		return err
	}
	return s.journal.update(nil, []string{id}, true, "", nil)
}

func (s *Service) checkManual(ctx context.Context, id string) error {
	event, ok := s.Event(ctx, id)
	if !ok {
		return ErrNotFound
	}
	if event.Origin != OriginManual {
		return ErrConflict
	}
	return nil
}
