package chstore

import (
	"context"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/model"
)

func TestRequestHealthRawAndLegacyRollups(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)
	start := c2r2LeaderboardStart
	now := start.Add(5 * time.Hour)
	s.nowFunc = func() time.Time { return now }
	events := make([]model.Event, 0, 210)
	for i, class := range []string{"client.invalid_request", "cached.overloaded", "", "rate_limited", "transport_failure", "auth_unavailable", ""} {
		event := c2r2LeaderboardEvent(i+1, "test-model", "test-provider", class == "")
		event.RequestedAt = start.Add(time.Duration(min(i, 2)) * time.Hour)
		if class != "" {
			event.ErrorClass = &class
		}
		if i == 6 {
			event.Outcome = "canceled"
			source := "client"
			event.CancellationSource = &source
		}
		events = append(events, event)
	}
	for i := 8; i <= 209; i++ {
		event := c2r2LeaderboardEvent(i, "test-model", "test-provider", true)
		event.RequestedAt = start.Add(2 * time.Hour)
		events = append(events, event)
	}
	c2r2WriteLeaderboardEvents(t, s, events)
	for _, retained := range []bool{false, true} {
		if retained {
			if _, err := s.ApplyRetention(ctx, start.Add(4*time.Hour), 1000); err != nil {
				t.Fatal(err)
			}
		}
		for _, tc := range []struct {
			name   string
			hour   int
			rate   string
			failed int64
			health int64
		}{
			{"client only", 0, "100.00", 1, 0},
			{"cached only", 1, "100.00", 1, 0},
			{"mixed", 2, "99.03", 3, 2},
			{"empty", 3, "", 0, 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				q := model.Query{SchemaVersion: 2, Operation: model.OperationSummary, TimeZone: "UTC", Start: start.Add(time.Duration(tc.hour) * time.Hour)}
				q.End = q.Start.Add(time.Hour)
				got, err := s.Summary(ctx, q)
				if err != nil {
					t.Fatal(err)
				}
				rate := ""
				if got.SuccessRate != nil {
					rate = *got.SuccessRate
				}
				if rate != tc.rate || got.Failed != tc.failed || got.HealthFailed != tc.health {
					t.Fatalf("rate %q, failed %d, health_failed %d", rate, got.Failed, got.HealthFailed)
				}
			})
		}
		q := model.Query{SchemaVersion: 2, Operation: model.OperationRequestHealth, TimeZone: "UTC", Start: start, End: now}
		result, err := s.RequestHealth(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		overall := result.Series[0]
		if len(result.Series) != 2 || overall.Model != nil || overall.Attempts != 209 || overall.HealthFailed != 2 || len(overall.Buckets) != 5 {
			t.Fatalf("request health: %+v", result)
		}
		if got := overall.Buckets[2]; got.Succeeded != 204 || got.Failures["provider.overloaded"] != 1 || got.Failures["cpa.network"] != 1 || got.Failures["cached.other"] != 1 {
			t.Fatalf("mixed bucket: %+v", got)
		}
		if got := overall.Buckets[3]; got.Attempts != 0 || len(got.Failures) != 0 {
			t.Fatalf("empty bucket: %+v", got)
		}
		if len(overall.Forecast) != 24 || overall.ForecastStatus != "ok" || !overall.Forecast[0].Start.Equal(now) {
			t.Fatalf("forecast: %s, %d points", overall.ForecastStatus, len(overall.Forecast))
		}
		q.Operation, q.Dimension = model.OperationDimensions, "failure"
		for _, filter := range []string{`"provider"`, `"provider.overloaded"`, `"rate_limited"`} {
			q.Filters = map[string]json.RawMessage{"error_class": json.RawMessage(filter)}
			page, err := s.Dimensions(ctx, q)
			if err != nil || len(page.Rows) != 1 || page.Rows[0].Value != "provider.overloaded" || page.Rows[0].UpstreamAttempts != 1 {
				t.Fatalf("failure dimension with %s: %+v, %v", filter, page.Rows, err)
			}
		}
		if !retained {
			q.Operation, q.Dimension, q.Filters = model.OperationModelLeaderboard, "", nil
			for _, width := range []time.Duration{time.Hour, 90 * 24 * time.Hour} {
				q.Start, q.End = start.Add(2*time.Hour), start.Add(2*time.Hour+width)
				board, err := s.ModelLeaderboard(ctx, q)
				if err != nil {
					t.Fatal(err)
				}
				rows := c2r2AwardRows(t, board, "most_reliable")
				if len(rows) != 1 || rows[0].Value != 204./206 || *rows[0].Failed != 3 || *rows[0].HealthFailed != 2 {
					t.Fatalf("reliability: %+v", rows)
				}
			}
		}
	}
}

func TestRequestHealthHourlyBucketsAtFractionalDST(t *testing.T) {
	start := time.Date(2026, 10, 3, 14, 30, 0, 0, time.UTC)
	q := model.Query{Start: start, End: start.Add(3 * time.Hour), TimeZone: "Australia/Lord_Howe", BucketWidth: "1h"}
	buckets, err := requestHealthBucketSequence(q)
	if err != nil {
		t.Fatal(err)
	}
	want := []time.Time{start, start.Add(30 * time.Minute), start.Add(90 * time.Minute), start.Add(150 * time.Minute)}
	if len(buckets) != len(want) {
		t.Fatalf("buckets: %+v", buckets)
	}
	for index, bucket := range buckets {
		if !bucket.start.Equal(want[index]) {
			t.Fatalf("bucket %d start %s want %s", index, bucket.start, want[index])
		}
	}
}

// Measures the real reader against a disposable ClickHouse database with 800k
// events in the seven-day window and another 800k in the preceding 83 days.
func BenchmarkRequestHealthAndLeaderboard(b *testing.B) {
	ctx := context.Background()
	store := openTestStore(b)
	end := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	store.nowFunc = func() time.Time { return end }
	insert := `INSERT INTO ` + store.table("analytics_events") + `
(attempt_id,requested_at_ns,model,key_id,provider,succeeded,error_class,session_digest,output_tokens,reasoning_tokens,accounting_schema,latency_ms,output_timing)
SELECT toString(number+?), ?+toInt64(number)*?, concat('model-',toString(number%40)),toString(number%20),
concat('provider-',toString(number%3)),number%11!=0,if(number%11=0,'rate_limited',NULL),
toString(intDiv(number,17)),100,20,'normalized-v1',2000,
?
FROM numbers(800000)`
	const timing = `{"version":1,"protocol":"responses","source":"source_reader","status":"observed","token_quality":"exact","coverage":"visible_deltas","last_arrival_ns":800000000,"arrival_count":10,"window_tokens":100}`
	for _, window := range []struct{ offset, days, span int64 }{{0, 90, 83}, {800000, 7, 7}} {
		if err := store.db.Conn().Exec(ctx, insert, window.offset, end.AddDate(0, 0, -int(window.days)).UnixNano(), window.span*int64(24*time.Hour)/800000, timing); err != nil {
			b.Fatal(err)
		}
	}
	b.Run("request-health-7d", func(b *testing.B) {
		q := model.Query{SchemaVersion: 2, Operation: model.OperationRequestHealth, Start: end.AddDate(0, 0, -7), End: end, TimeZone: "UTC"}
		b.ResetTimer()
		for range b.N {
			result, err := store.RequestHealth(ctx, q)
			if err != nil || len(result.Series) != 9 || result.Series[0].Attempts != 800000 {
				b.Fatalf("request health: %v, series %d", err, len(result.Series))
			}
		}
	})
	b.Run("model-leaderboard-90d", func(b *testing.B) {
		q := model.Query{SchemaVersion: 2, Operation: model.OperationModelLeaderboard, Start: end.AddDate(0, 0, -90), End: end, TimeZone: "UTC"}
		b.ResetTimer()
		for range b.N {
			result, err := store.ModelLeaderboard(ctx, q)
			if err != nil || len(result.Awards) != 5 || len(result.Awards[1].Rows) != 6 {
				b.Fatalf("leaderboard: %v, awards %d", err, len(result.Awards))
			}
		}
	})
}
