package chstore

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/backend"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/model"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/failureclass"
)

// EarliestRawEvent returns zero when no raw event remains.
func (s *Store) EarliestRawEvent(ctx context.Context) (time.Time, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.db == nil {
		return time.Time{}, ErrClosed
	}
	bounds, err := s.readCutoffs(ctx)
	if err != nil {
		return time.Time{}, err
	}
	threshold := int64(math.MinInt64)
	if bounds.rawSet {
		threshold = bounds.raw
	}
	var first *int64
	if err := s.db.Conn().QueryRow(ctx, "SELECT minOrNull(requested_at_ns) FROM "+s.table("analytics_events")+
		" FINAL WHERE is_deleted=0 AND requested_at_ns>=?", threshold).Scan(&first); err != nil {
		return time.Time{}, fmt.Errorf("query earliest raw event: %w", err)
	}
	if first == nil {
		return time.Time{}, nil
	}
	return time.Unix(0, *first).UTC(), nil
}

// A canceled request counts as succeeded in health figures but does not show that a provider works.
const providerAnswered = "(succeeded=1 AND coalesce(outcome,'')!='canceled')"

// workingModels leaves out models that never succeeded on a provider. The provider does not
// serve them or they are set up wrongly, so their failures say nothing about its state.
func (s *Store) workingModels() string {
	return "(provider,model) IN (SELECT provider, model FROM " + s.table("analytics_events") +
		" WHERE is_deleted=0 AND " + providerAnswered + ")"
}

// ProviderErrors lists 5xx answers, timeouts and connections that could not be made in
// [start, end). Overload messages and connections that broke off are left out, because a
// provider under load does both.
func (s *Store) ProviderErrors(ctx context.Context, start, end time.Time) ([]backend.ProviderError, map[string]time.Time, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.db == nil {
		return nil, nil, ErrClosed
	}
	raw, err := s.rawSelection(ctx, model.Query{Start: start, End: end}, "requested_at_ns", "provider", "model", "succeeded", "outcome", "error_class", "upstream_status_code")
	if err != nil {
		return nil, nil, err
	}
	// The last row of each provider carries its latest success.
	statement := "SELECT requested_at_ns, provider, model, failed, last_success, position=total FROM (" +
		"SELECT requested_at_ns, provider, model," +
		" succeeded=0 AND (class='provider.timeout' OR class='provider.unavailable' AND status>=500 OR class='cpa.network' AND status=0) AS failed," +
		" maxIf(requested_at_ns, " + providerAnswered + ") OVER w AS last_success," +
		" row_number() OVER w AS position, count() OVER (PARTITION BY provider) AS total" +
		" FROM (SELECT *, " + failureclass.SQL("coalesce(error_class,'')") + " AS class, toInt32(coalesce(upstream_status_code,0)) AS status FROM (" + raw.SQL + "))" +
		" WHERE provider NOT IN ('','cpa','mixed') AND " + s.workingModels() +
		" WINDOW w AS (PARTITION BY provider ORDER BY requested_at_ns ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)" +
		") WHERE failed OR position=total ORDER BY requested_at_ns"
	rows, err := s.db.Conn().Query(ctx, statement, raw.Args...)
	if err != nil {
		return nil, nil, fmt.Errorf("query provider errors: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var result []backend.ProviderError
	successes := make(map[string]time.Time)
	for rows.Next() {
		var ns, success int64
		var provider, model string
		var failed, last bool
		if err := rows.Scan(&ns, &provider, &model, &failed, &success, &last); err != nil {
			return nil, nil, err
		}
		item := backend.ProviderError{At: time.Unix(0, ns).UTC(), Provider: provider, Model: model}
		if success != 0 {
			item.LastSuccess = time.Unix(0, success).UTC()
		}
		if failed {
			result = append(result, item)
		}
		if last {
			successes[provider] = item.LastSuccess
		}
	}
	return result, successes, rows.Err()
}

// ProviderFailureBuckets aggregates raw events in [start, end). Retained
// rollups cannot resolve the five-minute intervals used by incident rules.
// A 429 limits the caller unless its message blames the server. Errors that CPA replayed
// never reached the provider, so they are no attempts.
func (s *Store) ProviderFailureBuckets(ctx context.Context, start, end time.Time) ([]backend.FailureBucket, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.db == nil {
		return nil, ErrClosed
	}
	raw, err := s.rawSelection(ctx, model.Query{Start: start, End: end}, "requested_at_ns", "provider", "model", "succeeded", "error_class", "upstream_status_code", "upstream_error_body")
	if err != nil {
		return nil, err
	}
	const width = int64(5 * time.Minute)
	statement := fmt.Sprintf("SELECT intDiv(requested_at_ns,%d)*%d AS bucket, provider,", width, width) +
		" if(succeeded=1,''," + failureclass.SQL("if(error_class='rate_limited' AND coalesce(upstream_status_code,0)<500"+
		" OR error_class='provider.overloaded' AND coalesce(upstream_status_code,0) BETWEEN 400 AND 499"+
		" AND NOT match(coalesce(upstream_error_body,''),'(?i)overloaded|server_error'),'provider.rate_limited',coalesce(error_class,''))") + ") AS class," +
		" toInt64(count()), groupUniqArrayIf(model, model!='' AND class IN " +
		" ('provider.overloaded','provider.unavailable','provider.timeout','provider.connection','cpa.network'))" +
		" FROM (" + raw.SQL + ") WHERE " + s.workingModels() + " GROUP BY bucket, provider, class ORDER BY bucket, provider, class"
	rows, err := s.db.Conn().Query(ctx, statement, raw.Args...)
	if err != nil {
		return nil, fmt.Errorf("query provider failure buckets: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var result []backend.FailureBucket
	for rows.Next() {
		var ns, count int64
		var provider, class string
		var models []string
		if err := rows.Scan(&ns, &provider, &class, &count, &models); err != nil {
			return nil, err
		}
		at := time.Unix(0, ns).UTC()
		if len(result) == 0 || result[len(result)-1].Start != at || result[len(result)-1].Provider != provider {
			result = append(result, backend.FailureBucket{
				Start: at, Provider: provider, Failures: make(map[string]int64), Models: make(map[string][]string),
			})
		}
		bucket := &result[len(result)-1]
		if !strings.HasPrefix(class, "cached.") {
			bucket.Attempts += count
		}
		if class != "" {
			bucket.Failures[class] = count
			if len(models) != 0 {
				bucket.Models[class] = models
			}
		}
	}
	return result, rows.Err()
}
