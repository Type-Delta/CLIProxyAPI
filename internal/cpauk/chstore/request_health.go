package chstore

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/aggregate"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/model"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/failureclass"
)

type healthSeriesData struct {
	attempts, healthFailed int64
	display                map[int64]model.RequestHealthBucket
	hourly                 map[int64]*healthHour
}

func (s *Store) RequestHealth(ctx context.Context, q model.Query) (model.RequestHealth, error) {
	if err := s.validateQuery(&q, model.OperationRequestHealth); err != nil {
		return model.RequestHealth{}, err
	}
	if q.Grain == "" {
		q.Grain = "day"
		if q.End.Sub(q.Start) <= 8*24*time.Hour {
			q.Grain = "hour"
		}
	}
	q.BucketWidth = "1h"
	if q.Grain == "day" {
		q.BucketWidth = "1d"
	}
	buckets, err := requestHealthBucketSequence(q)
	if err != nil {
		return model.RequestHealth{}, err
	}

	now := s.now()
	hours := 24
	if q.ForecastHours != nil {
		hours = *q.ForecastHours
	}
	if q.End.Before(now.Add(-time.Hour)) {
		hours = 0
	}
	forecastStart := now.Truncate(time.Hour)
	trainingStart := forecastStart
	if hours > 0 {
		trainingStart = forecastStart.Add(-time.Duration(healthTrainingHours+1) * time.Hour)
	}
	overall, models, err := s.readHealthSeries(ctx, q, trainingStart, forecastStart)
	if err != nil {
		return model.RequestHealth{}, err
	}
	ranked := make([]string, 0, len(models))
	for name, data := range models {
		if name != "" && data.attempts > 0 {
			ranked = append(ranked, name)
		}
	}
	slices.SortFunc(ranked, func(a, b string) int {
		if models[a].attempts == models[b].attempts {
			return strings.Compare(a, b)
		}
		if models[a].attempts > models[b].attempts {
			return -1
		}
		return 1
	})
	limit := 8
	if q.Models != nil {
		limit = *q.Models
	}
	result := model.RequestHealth{
		Meta: responseMeta(q), Start: q.Start, End: q.End, Grain: q.Grain, Classes: failureclass.All(),
		Series: make([]model.RequestHealthSeries, 0, 1+min(limit, len(ranked))),
	}
	result.Series = append(result.Series, overall.series(nil, buckets, hours, trainingStart, forecastStart))
	for _, name := range ranked[:min(limit, len(ranked))] {
		result.Series = append(result.Series, models[name].series(&name, buckets, hours, trainingStart, forecastStart))
	}
	return result, nil
}

func requestHealthBucketSequence(q model.Query) ([]analyticsBucket, error) {
	if q.BucketWidth == "1d" {
		return analyticsBucketSequence(q, q.BucketWidth)
	}
	bucketer, err := aggregate.NewBucketer(q.TimeZone, q.BucketWidth)
	if err != nil {
		return nil, err
	}
	loc, err := time.LoadLocation(q.TimeZone)
	if err != nil {
		return nil, err
	}
	// Step through transitions as well as hour boundaries. A fractional
	// offset change can start a different local bucket inside the old hour.
	seen := make(map[int64]bool)
	buckets := make([]analyticsBucket, 0)
	for at := q.Start; at.Before(q.End); {
		start, end, err := bucketer.Bounds(at)
		if err != nil {
			return nil, err
		}
		if key := start.UnixNano(); !seen[key] {
			if len(buckets) >= model.MaxBuckets {
				return nil, fmt.Errorf("request health exceeds %d buckets", model.MaxBuckets)
			}
			seen[key] = true
			buckets = append(buckets, analyticsBucket{start: start, end: end})
		}
		_, transition := at.In(loc).ZoneBounds()
		if transition.After(at) && transition.Before(end) {
			end = transition.UTC()
		}
		at = end
	}
	slices.SortFunc(buckets, func(a, b analyticsBucket) int { return a.start.Compare(b.start) })
	return buckets, nil
}

func (s *Store) readHealthSeries(ctx context.Context, q model.Query, trainingStart, forecastStart time.Time) (*healthSeriesData, map[string]*healthSeriesData, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ctx = withReadCutoffs(ctx)
	if s.db == nil {
		return nil, nil, ErrClosed
	}
	if err := s.validateRetainedRange(ctx, q); err != nil {
		return nil, nil, err
	}

	// Scan the union of the two time ranges once. An event inside both ranges
	// contributes to the requested local bucket and the forecast's UTC hour.
	scan := q
	trainingHours := int(forecastStart.Sub(trainingStart) / time.Hour)
	if trainingHours > 0 {
		if trainingStart.Before(scan.Start) {
			scan.Start = trainingStart
		}
		if forecastStart.After(scan.End) {
			scan.End = forecastStart
		}
	}
	raw, err := s.rawSelection(ctx, scan, "requested_at_ns", "model", "succeeded", "error_class")
	if err != nil {
		return nil, nil, err
	}
	retained, err := s.retainedSelection(ctx, scan, false, "bucket_start_ns", "bucket_end_ns", "model", "succeeded", "error_class", "upstream_attempts")
	if err != nil {
		return nil, nil, err
	}

	hourNS := int64(time.Hour)
	utcHour := fmt.Sprintf("toInt64(intDiv(at_ns, %d) * %d)", hourNS, hourNS)
	statement := `SELECT part, if(part=1,` + coreBucketExpression("at_ns", q) + `,` + utcHour + `) AS bucket,
 model, if(healthy=1,'',` + failureclass.SQL("coalesce(error_class,'')") + `) AS class,
 toInt64(sum(upstream_attempts)), toInt64(sumIf(upstream_attempts, healthy=1))
 FROM (SELECT requested_at_ns AS at_ns, toInt64(0) AS span_ns, model, succeeded AS healthy, error_class,
 toInt64(1) AS upstream_attempts FROM (` + raw.SQL + `)
 UNION ALL SELECT bucket_start_ns AS at_ns, bucket_end_ns-bucket_start_ns AS span_ns,
 model, succeeded AS healthy, error_class, upstream_attempts FROM (` + retained.SQL + `))
 ARRAY JOIN arrayFilter(x -> x!=0, [if(at_ns>=? AND at_ns<?,1,0),
 if(at_ns>=? AND at_ns<? AND (span_ns=0 OR (span_ns=` + fmt.Sprint(hourNS) + ` AND at_ns=` + utcHour + `)),2,0)]) AS part
 GROUP BY part, bucket, model, class`
	args := append(raw.Args, retained.Args...)
	args = append(args, q.Start.UnixNano(), q.End.UnixNano(), trainingStart.UnixNano(), forecastStart.UnixNano())
	rows, err := s.db.Conn().Query(ctx, statement, args...)
	if err != nil {
		return nil, nil, fmt.Errorf("query request health: %w", err)
	}
	defer func() { _ = rows.Close() }()

	newSeries := func() *healthSeriesData {
		return &healthSeriesData{
			display: make(map[int64]model.RequestHealthBucket),
			hourly:  make(map[int64]*healthHour),
		}
	}
	overall, models := newSeries(), make(map[string]*healthSeriesData)
	for rows.Next() {
		var part uint8
		var bucket, attempts, succeeded int64
		var name, class string
		if err := rows.Scan(&part, &bucket, &name, &class, &attempts, &succeeded); err != nil {
			return nil, nil, err
		}
		data := models[name]
		if data == nil {
			data = newSeries()
			models[name] = data
		}
		for _, series := range []*healthSeriesData{overall, data} {
			if part == 2 {
				hour := series.hourly[bucket]
				if hour == nil {
					hour = &healthHour{start: time.Unix(0, bucket).UTC()}
					series.hourly[bucket] = hour
				}
				hour.succeeded += succeeded
				if index, ok := providerHealthClassIndex[class]; ok {
					hour.addFailure(index, attempts-succeeded)
				}
				continue
			}
			point := series.display[bucket]
			point.Attempts += attempts
			point.Succeeded += succeeded
			if class != "" {
				if point.Failures == nil {
					point.Failures = make(map[string]int64)
				}
				point.Failures[class] += attempts - succeeded
			}
			series.display[bucket] = point
			series.attempts += attempts
			if failureclass.CountsAgainstHealth(class) {
				series.healthFailed += attempts - succeeded
			}
		}
	}
	return overall, models, rows.Err()
}

func (data *healthSeriesData) series(name *string, sequence []analyticsBucket, forecastHours int, trainingStart, forecastStart time.Time) model.RequestHealthSeries {
	series := model.RequestHealthSeries{
		Model: name, Attempts: data.attempts, HealthFailed: data.healthFailed,
		Buckets: make([]model.RequestHealthBucket, 0, len(sequence)), ForecastStatus: "insufficient_data",
	}
	for _, bounds := range sequence {
		bucket := data.display[bounds.start.UnixNano()]
		bucket.Start = bounds.start
		if bucket.Failures == nil {
			bucket.Failures = map[string]int64{}
		}
		series.Buckets = append(series.Buckets, bucket)
	}
	if forecastHours > 0 {
		history := make([]healthHour, int(forecastStart.Sub(trainingStart)/time.Hour))
		for index := range history {
			at := trainingStart.Add(time.Duration(index) * time.Hour)
			history[index].start = at
			if hour := data.hourly[at.UnixNano()]; hour != nil {
				history[index] = *hour
			}
		}
		series.Forecast = forecastRequestHealth(history, forecastHours)
		if len(series.Forecast) != 0 {
			series.ForecastStatus = "ok"
		}
	}
	return series
}
