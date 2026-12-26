package chstore

import (
	"context"
	"fmt"
	"strings"
	"time"
)

type reclassifyBucket struct {
	c4bBucket
	first, last int64
}

// Rollups normally replace their raw sources. Published snapshots can still
// have raw rows during retention recovery. Rebuild these complete snapshots
// and let remaining retained history use read-time class normalization.
func (s *Store) refreshReclassifiedRollups(ctx context.Context, events []reclassifyEvent) error {
	times := make([]int64, 0, len(events))
	owners := make([]string, 0, len(events))
	for _, event := range events {
		times = append(times, event.At)
		owners = append(owners, event.owner)
	}
	statement := `SELECT grain,bucket_start_ns,bucket_end_ns,import_batch_id,min(first_activity_ns),max(last_activity_ns)
FROM ` + s.table("analytics_rollups") + " FINAL WHERE is_deleted=0 AND bucket_start_ns<=? AND bucket_end_ns>? AND " +
		s.c4bPublishedPredicate() + `
GROUP BY grain,bucket_start_ns,bucket_end_ns,import_batch_id
HAVING countIf(succeeded=0)>0 AND arrayExists((at,owner) -> at>=bucket_start_ns AND at<bucket_end_ns AND owner=import_batch_id,?,?)`
	rows, err := s.db.Conn().Query(ctx, statement, times[len(times)-1], times[0], times, owners)
	if err != nil {
		return fmt.Errorf("find raw-backed analytics rollups: %w", err)
	}
	var buckets []reclassifyBucket
	for rows.Next() {
		var bucket reclassifyBucket
		if err = rows.Scan(&bucket.Grain, &bucket.Start, &bucket.End, &bucket.Batch, &bucket.first, &bucket.last); err != nil {
			_ = rows.Close()
			return err
		}
		buckets = append(buckets, bucket)
	}
	err = rows.Err()
	_ = rows.Close()
	if err != nil {
		return err
	}
	for _, bucket := range buckets {
		if err = s.reclassifyRollup(ctx, bucket); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) reclassifyRollup(ctx context.Context, bucket reclassifyBucket) error {
	source := " FROM " + s.table("analytics_events") + ` FINAL WHERE is_deleted=0
AND retained_generation=0 AND requested_at_ns>=? AND requested_at_ns<=? AND ifNull(import_batch_id,'')=?`
	sourceArgs := []any{bucket.first, bucket.last, bucket.Batch}
	// A snapshot is safe to replace only if the raw rows can reproduce its
	// activity bounds, other dimensions and accounting with classes collapsed.
	// This excludes expired sources and snapshots changed by other maintenance.
	dimensions := strings.Replace(c4bDimensions, ",error_class,", ",", 1)
	rawDimensions := strings.Replace(c4bRawDimensions, ",ifNull(error_class,''),", ",", 1)
	raw := "SELECT " + rawDimensions + ",toInt64(count()),min(requested_at_ns),max(requested_at_ns)," + c4bSums + source + " GROUP BY " + rawDimensions
	retained := "SELECT " + dimensions + ",sum(upstream_attempts),min(first_activity_ns),max(last_activity_ns)," + c4bSums +
		" FROM " + s.table("analytics_rollups") + " FINAL WHERE grain=? AND bucket_start_ns=? AND bucket_end_ns=? AND import_batch_id=? AND is_deleted=0 AND " + s.c4bPublishedPredicate() + " GROUP BY " + dimensions
	var different uint64
	args := append(sourceArgs, bucket.Grain, bucket.Start, bucket.End, bucket.Batch)
	err := s.db.Conn().QueryRow(ctx, "SELECT count() FROM (SELECT * FROM ("+raw+" UNION ALL "+retained+") GROUP BY ALL HAVING count()!=2)", args...).Scan(&different)
	if err != nil {
		return err
	}
	if different != 0 {
		return nil
	}
	generation := s.nextVersion()
	totals := "INSERT INTO " + s.table("analytics_rollups") + " (" + c4bRollupColumns + ",version,is_deleted,generation)" +
		" SELECT ?,?,?,min(requested_at_ns),max(requested_at_ns)," + c4bRawDimensions +
		",toInt64(uniqExact(proxy_request_id)),toInt64(count())," + c4bSums + ",?,toUInt8(0),?" + source + " GROUP BY " + c4bRawDimensions
	requests := "INSERT INTO " + s.table("analytics_request_rollups") + " (" + c4bRequestColumns + ",version,is_deleted,generation)" +
		" SELECT DISTINCT ?,?,?,proxy_request_id," + c4bRawDimensions + ",?,toUInt8(0),?" + source
	for _, statement := range []string{totals, requests} {
		if err = ctx.Err(); err != nil {
			return err
		}
		args := []any{bucket.Grain, bucket.Start, bucket.End, s.nextVersion(), generation}
		if err = s.db.Conn().Exec(synchronousWriteContext(ctx), statement, append(args, sourceArgs...)...); err != nil {
			return fmt.Errorf("stage reclassified analytics rollup: %w", err)
		}
	}
	if err = c4bStep(ctx, "reclassify:rollups-staged"); err != nil {
		return err
	}
	defer s.invalidateHistory(time.Unix(0, bucket.Start), time.Unix(0, bucket.End))
	return s.c4bPublishHeads(ctx, []c4bBucket{bucket.c4bBucket}, generation)
}
