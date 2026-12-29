package chstore

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/model"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/timeline"
)

func TestProviderFailureBucketsReadRawEvents(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)
	start := c2r2LeaderboardStart.UTC().Truncate(5 * time.Minute)
	s.nowFunc = func() time.Time { return start.Add(4 * time.Hour) }
	if first, err := s.EarliestRawEvent(ctx); err != nil || !first.IsZero() {
		t.Fatalf("empty earliest event = %s, %v", first, err)
	}
	var events []model.Event
	for i, row := range []struct {
		provider, name, class string
		offset                time.Duration
		status                int
		body                  string
	}{
		{"anthropic", "other", "", -20 * time.Minute, 200, ""},
		{"openai", "gpt", "", -20 * time.Minute, 200, ""},
		{"anthropic", "claude", "provider.overloaded", time.Second, 529, ""},
		{"openai", "never-worked", "provider.unavailable", 2 * time.Minute, 503, ""},
		{"anthropic", "claude", "provider.overloaded", time.Minute, 200, ""},
		{"anthropic", "other", "provider.overloaded", time.Minute, 429, `{"detail":"Rate limit exceeded"}`},
		{"anthropic", "claude", "provider.overloaded", time.Minute, 429, `{"error":{"message":"The service may be temporarily Overloaded"}}`},
		{"anthropic", "claude", "rate_limited", time.Minute, 529, ""},
		{"anthropic", "other", "rate_limited", time.Minute, 429, ""},
		{"anthropic", "claude", "cached.overloaded", time.Minute, 0, ""},
		{"anthropic", "claude", "", time.Minute, 200, ""},
		{"openai", "gpt", "transport_failure", 3 * time.Minute, 0, ""},
		{"openai", "gpt", "upstream_unavailable", 5 * time.Minute, 503, ""},
		{"openai", "gpt", "provider.connection", 11 * time.Minute, 200, ""},
		{"openai", "gpt", "provider.timeout", 21 * time.Minute, 200, ""},
		{"openai", "gpt", "cpa.network", 22 * time.Minute, 0, "dial tcp [2001:db8::1]:443: connect: network is unreachable"},
		{"openai", "gpt", "provider.timeout", 23 * time.Minute, 504, ""},
		{"openai", "gpt", "provider.unavailable", 23*time.Minute + time.Second, 503, "backend network is unreachable"},
		{"openai", "gpt", "provider.overloaded", 24 * time.Minute, 429, "We are experiencing unexpectedly high load"},
		{"brandnew", "never-worked-auth", "provider.auth_rejected", 31 * time.Minute, 401, ""},
		{"brandnew", "never-worked-denied", "provider.service_denied", 32 * time.Minute, 403, ""},
	} {
		event := c2r2LeaderboardEvent(i+1, row.name, row.provider, row.class == "")
		event.RequestedAt = start.Add(row.offset)
		if row.class != "" {
			event.ErrorClass = &row.class
		}
		event.UpstreamStatusCode = nil
		if row.status != 0 {
			event.UpstreamStatusCode = &row.status
		}
		if row.body != "" {
			event.UpstreamErrorBody = &row.body
		}
		events = append(events, event)
	}
	c2r2WriteLeaderboardEvents(t, s, events)
	if first, err := s.EarliestRawEvent(ctx); err != nil || first != events[0].RequestedAt {
		t.Fatalf("earliest event = %s, %v, want %s", first, err, events[0].RequestedAt)
	}
	got, err := s.ProviderFailureBuckets(ctx, start, start.Add(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0].Provider != "anthropic" || got[0].Attempts != 7 ||
		!reflect.DeepEqual(got[0].Failures, map[string]int64{"provider.overloaded": 4, "cached.overloaded": 1, "provider.rate_limited": 2}) ||
		!reflect.DeepEqual(got[0].Models["provider.overloaded"], []string{"claude"}) ||
		got[1].Failures["cpa.network"] != 1 || got[2].Start != start.Add(5*time.Minute) || got[2].Failures["provider.unavailable"] != 1 {
		t.Fatalf("incorrect raw buckets: %+v", got)
	}
	providerErrors, successes, err := s.ProviderErrors(ctx, start, start.Add(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if len(providerErrors) != 2 || providerErrors[0].Provider != "openai" || !providerErrors[0].LastSuccess.IsZero() ||
		!providerErrors[1].At.Equal(start.Add(5*time.Minute)) || providerErrors[1].Model != "gpt" || !successes["openai"].IsZero() ||
		!successes["anthropic"].Equal(start.Add(time.Minute)) {
		t.Fatalf("incorrect provider errors: %+v, successes %v", providerErrors, successes)
	}
	providerErrors, _, err = s.ProviderErrors(ctx, start.Add(20*time.Minute), start.Add(25*time.Minute))
	if err != nil || len(providerErrors) != 2 || !providerErrors[0].At.Equal(start.Add(23*time.Minute)) {
		t.Fatalf("incorrect outage errors: %+v, %v", providerErrors, err)
	}
	got, err = s.ProviderFailureBuckets(ctx, start.Add(20*time.Minute), start.Add(25*time.Minute))
	if err != nil || len(got) != 1 || got[0].Failures["provider.overloaded"] != 1 {
		t.Fatalf("incorrect overload buckets: %+v, %v", got, err)
	}
	got, err = s.ProviderFailureBuckets(ctx, start.Add(30*time.Minute), start.Add(35*time.Minute))
	if err != nil || len(got) != 1 || got[0].Provider != "brandnew" ||
		got[0].Failures["provider.auth_rejected"] != 1 || got[0].Failures["provider.service_denied"] != 1 ||
		!reflect.DeepEqual(got[0].Models["provider.auth_rejected"], []string{"never-worked-auth"}) ||
		!reflect.DeepEqual(got[0].Models["provider.service_denied"], []string{"never-worked-denied"}) {
		t.Fatalf("access errors on never-worked models missing from buckets: %+v, %v", got, err)
	}
	if _, err := s.ApplyRetention(ctx, start.Add(3*time.Hour), 1000); err != nil {
		t.Fatal(err)
	}
	got, err = s.ProviderFailureBuckets(ctx, start, start.Add(10*time.Minute))
	if err != nil || len(got) != 0 {
		t.Fatalf("retained rollups leaked into raw buckets: %+v, %v", got, err)
	}
	if first, err := s.EarliestRawEvent(ctx); err != nil || !first.IsZero() {
		t.Fatalf("retained earliest event = %s, %v", first, err)
	}
}

// The incident recorder on a store opened the way a server does it, with the real clock.
func TestIncidentRecorderOnOpenedStore(t *testing.T) {
	s := openTestStore(t)
	start := time.Now().UTC().Add(-2 * time.Hour).Truncate(5 * time.Minute)
	unavailable, status := "provider.unavailable", 503
	var events []model.Event
	for i, minute := range []int{0, 11, 12, 14, 16, 18, 30} {
		event := c2r2LeaderboardEvent(i+1, "gpt", "openai", minute == 0 || minute == 30)
		event.RequestedAt = start.Add(time.Duration(minute) * time.Minute)
		event.UpstreamStatusCode = nil
		if minute != 0 && minute != 30 {
			event.ErrorClass, event.UpstreamStatusCode = &unavailable, &status
		}
		events = append(events, event)
	}
	c2r2WriteLeaderboardEvents(t, s, events)
	service, err := timeline.New(timeline.Options{Path: filepath.Join(t.TempDir(), "timeline.json")})
	if err != nil {
		t.Fatal(err)
	}
	recorder := timeline.NewIncidentRecorder(service.Journal(), s, nil)
	for range 2 {
		if err := recorder.Run(t.Context()); err != nil {
			t.Fatal(err)
		}
		found := service.Journal().Select(nil)
		if len(found) != 1 || found[0].Kind != timeline.KindOutage || found[0].End == nil ||
			!found[0].Start.Equal(start.Add(11*time.Minute)) || !found[0].End.Equal(start.Add(18*time.Minute)) {
			t.Fatalf("incorrect incidents: %+v", found)
		}
	}
}
