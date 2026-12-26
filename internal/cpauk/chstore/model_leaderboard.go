package chstore

import (
	"context"
	"fmt"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/model"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/failureclass"
)

// ModelLeaderboard ranks raw attempts using the SQLite award thresholds and
// nearest-rank percentiles. Only the six winning rows per award leave ClickHouse.
func (s *Store) ModelLeaderboard(ctx context.Context, query model.Query) (model.ModelLeaderboard, error) {
	if err := s.validateQuery(&query, model.OperationModelLeaderboard); err != nil {
		return model.ModelLeaderboard{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	ctx = withReadCutoffs(ctx)
	if s.db == nil {
		return model.ModelLeaderboard{}, ErrClosed
	}
	if !s.retentionCutoff.IsZero() && query.Start.Before(s.retentionCutoff) {
		return model.ModelLeaderboard{}, RetainedRangeError{Cutoff: s.retentionCutoff}
	}
	raw, err := s.rawSelection(ctx, query, "model", "provider", "succeeded", "session_digest", "key_id", "latency_ms", "output_tokens", "reasoning_tokens", "accounting_schema", "output_timing", "outcome", "error_class")
	if err != nil {
		return model.ModelLeaderboard{}, err
	}
	statement := `WITH evidence AS (SELECT *, ` + c2r2SpeedSQL() + ` AS speed,
 if(accounting_schema='normalized-v1',output_tokens,output_tokens+reasoning_tokens) AS generated,
 succeeded=1 AND coalesce(outcome,'')!='canceled' AS eligible FROM (` + raw.SQL + `) WHERE model!=''),
 stats AS (SELECT model, toInt64(count()) AS attempts, toInt64(countIf(succeeded=0)) AS failed,
 toInt64(countIf(succeeded=0 AND (` + failureclass.HealthFailureSQL("error_class") + `))) AS health_failed,
 toInt64(uniqExact(provider)) AS providers, toInt64(uniqExactIf(session_digest,coalesce(session_digest,'')!='')) AS sessions,
 arraySort(groupArrayIf(assumeNotNull(speed),eligible AND speed IS NOT NULL)) AS speeds,
 arraySort(groupArrayIf(generated,eligible AND accounting_schema!='raw-fallback-v1' AND generated>0)) AS talkative,
 sumIf(reasoning_tokens,eligible AND accounting_schema!='raw-fallback-v1' AND generated>0) AS reasoning,
 sumIf(generated,eligible AND accounting_schema!='raw-fallback-v1' AND generated>0) AS generated_total FROM evidence GROUP BY model),
 session_keys AS (
 SELECT model,assumeNotNull(session_digest) AS digest,key_id,sum(latency_ms) AS key_latency,toInt64(count()) AS key_samples
 FROM evidence WHERE session_digest IS NOT NULL AND session_digest!=''
 GROUP BY model,digest,key_id),
 session_totals AS (
 SELECT model,digest,sum(key_latency) AS latency,sum(key_samples) AS samples,argMin(key_id,tuple(-key_latency,key_id)) AS key_id
 FROM session_keys GROUP BY model,digest),
 marathon AS (
 SELECT model,argMin(tuple(latency,samples,key_id),tuple(-latency,digest)) AS best,toUInt8(1) AS has_marathon
 FROM session_totals GROUP BY model),
 awards AS (
 SELECT tupleElement(award,1) AS metric,model,tupleElement(award,2) AS value,
 tupleElement(award,3) AS tie,tupleElement(award,4) AS providers,
 tupleElement(award,5) AS attempts,tupleElement(award,6) AS failed,
 tupleElement(award,7) AS samples,tupleElement(award,8) AS share,
 tupleElement(award,9) AS key_id,tupleElement(award,11) AS health_failures
 FROM (SELECT stats.model,arrayJoin(arrayFilter(x -> tupleElement(x,10),[
 tuple('most_used',toFloat64(sessions),sessions,toNullable(providers),CAST(NULL AS Nullable(Int64)),CAST(NULL AS Nullable(Int64)),CAST(NULL AS Nullable(Int64)),CAST(NULL AS Nullable(Float64)),CAST(NULL AS Nullable(String)),sessions>0,CAST(NULL AS Nullable(Int64))),
 tuple('most_reliable',if(attempts=failed AND health_failed=0,1.,toFloat64(attempts-failed)/greatest(attempts-failed+health_failed,1)),attempts,NULL,toNullable(attempts),toNullable(failed),NULL,NULL,CAST(NULL AS Nullable(String)),attempts>=200,toNullable(health_failed)),
 tuple('speed',toFloat64(arrayElement(speeds,toUInt64(ceil(length(speeds)*0.70)))),toInt64(length(speeds)),NULL,toNullable(attempts-failed),NULL,toNullable(toInt64(length(speeds))),NULL,CAST(NULL AS Nullable(String)),length(speeds)>0 AND arrayElement(speeds,toUInt64(ceil(length(speeds)*0.70)))>=80,CAST(NULL AS Nullable(Int64))),
 tuple('most_talkative',toFloat64(arrayElement(talkative,toUInt64(ceil(length(talkative)*0.95)))),toInt64(length(talkative)),NULL,NULL,NULL,toNullable(toInt64(length(talkative))),toNullable(least(1.,toFloat64(reasoning)/generated_total)),CAST(NULL AS Nullable(String)),length(talkative)>0,CAST(NULL AS Nullable(Int64))),
 tuple('marathon',toFloat64(tupleElement(marathon.best,1)),toInt64(tupleElement(marathon.best,2)),NULL,NULL,NULL,toNullable(toInt64(tupleElement(marathon.best,2))),CAST(NULL AS Nullable(Float64)),toNullable(tupleElement(marathon.best,3)),marathon.has_marathon=1,CAST(NULL AS Nullable(Int64)))
 ])) AS award FROM stats LEFT JOIN marathon ON stats.model=marathon.model)
 ) SELECT metric,model,value,providers,attempts,failed,samples,share,key_id,health_failures FROM awards ORDER BY metric,value DESC,tie DESC,model LIMIT 6 BY metric`
	rows, err := s.db.Conn().Query(ctx, statement, raw.Args...)
	if err != nil {
		return model.ModelLeaderboard{}, fmt.Errorf("query model leaderboard: %w", err)
	}
	defer func() { _ = rows.Close() }()
	result := model.ModelLeaderboard{Start: query.Start, End: query.End, Awards: []model.ModelLeaderboardAward{}}
	indices := map[string]int{}
	for _, metric := range []string{"most_used", "most_reliable", "speed", "most_talkative", "marathon"} {
		indices[metric] = len(result.Awards)
		result.Awards = append(result.Awards, model.ModelLeaderboardAward{Metric: metric, Rows: []model.ModelLeaderboardRow{}})
	}
	for rows.Next() {
		var metric string
		var row model.ModelLeaderboardRow
		if err := rows.Scan(&metric, &row.Model, &row.Value, &row.Providers, &row.Attempts, &row.Failed, &row.Samples, &row.ReasoningShare, &row.KeyID, &row.HealthFailed); err != nil {
			return model.ModelLeaderboard{}, err
		}
		award := &result.Awards[indices[metric]]
		row.Rank = len(award.Rows) + 1
		award.Rows = append(award.Rows, row)
	}
	return result, rows.Err()
}

// c2r2SpeedSQL mirrors OutputTiming.Validate and ArrivalThroughput for observed
// windows. Unavailable timing and legacy generation_time_ms never produce TPS.
func c2r2SpeedSQL() string {
	// Extract the timing fields together so each event's JSON is parsed once.
	fields := []string{
		"version Int64", "protocol String", "source String", "status String", "reason String",
		"token_quality String", "coverage String", "first_arrival_ns Int64", "last_arrival_ns Int64",
		"arrival_count Int64", "window_tokens Int64", "first_batch_bytes Int64", "total_bytes Int64",
		"largest_batch_bytes Int64", "max_interarrival_ns Int64",
	}
	timing := "JSONExtract(output_timing, 'Tuple(" + strings.Join(fields, ",") + ")')"
	// Bind the parsed tuple to a lambda argument. The single-element array
	// evaluates the JSON expression once and returns one nullable sample.
	return `arrayElement(arrayMap(t -> if(
 t.version=1 AND t.protocol IN ('chat','claude','responses','gemini','kiro')
 AND t.source IN ('source_reader','websocket_reader') AND t.status='observed' AND t.reason=''
 AND t.token_quality IN ('exact','estimated') AND t.coverage IN ('visible_deltas','wire_deltas')
 AND t.first_arrival_ns>=0 AND t.last_arrival_ns-t.first_arrival_ns>=100000000
 AND t.arrival_count>=3 AND t.window_tokens>=16
 AND t.first_batch_bytes>=0 AND t.total_bytes>=0 AND t.largest_batch_bytes>=0 AND t.max_interarrival_ns>=0
 AND t.first_batch_bytes<=t.total_bytes AND t.first_batch_bytes<=t.largest_batch_bytes
 AND t.largest_batch_bytes<=t.total_bytes AND t.max_interarrival_ns<=t.last_arrival_ns-t.first_arrival_ns,
 toFloat64(t.window_tokens)*1000000000/toFloat64(t.last_arrival_ns-t.first_arrival_ns),
 CAST(NULL AS Nullable(Float64))), [` + timing + `]), 1)`
}
