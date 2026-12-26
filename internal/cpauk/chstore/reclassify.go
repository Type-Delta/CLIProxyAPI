package chstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/ext"
	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/failureclass"
)

// Increment the job version when a classifier change needs to revisit history.
const reclassifyVersion = "v1"
const reclassifyJob = "analytics-failure-reclassification:" + reclassifyVersion
const reclassifyBatchSize = 1000

type reclassifyCursor struct {
	At int64  `json:"requested_at_ns"`
	ID string `json:"attempt_id"`
}

type reclassifyEvent struct {
	reclassifyCursor
	requestID, owner, class, raw, proxyError string
	input                                    failureclass.Input
	hasResponse                              bool
}

// ReclassifyFailures upgrades stored failed attempts once per classifier
// version. Each acknowledged batch precedes its checkpoint. Repeating a batch
// after an interrupted write compares the current class before inserting.
func (s *Store) ReclassifyFailures(ctx context.Context) error {
	return s.reclassifyFailures(ctx, reclassifyBatchSize)
}

func (s *Store) reclassifyFailures(ctx context.Context, limit int) error {
	// Reprice reads payloads before acquiring mu to publish, so it must not
	// read a version whose class this job can change before reprice publishes.
	if err := lockReclassification(ctx, s.repriceMu.TryLock); err != nil {
		return err
	}
	defer s.repriceMu.Unlock()

	if err := lockReclassification(ctx, s.mu.TryLock); err != nil {
		return err
	}
	cursor, ceiling, done, err := s.beginReclassification(ctx)
	s.mu.Unlock()
	if err != nil || done {
		return err
	}

	for {
		if err = lockReclassification(ctx, s.mu.TryLock); err != nil {
			return err
		}
		next, done, err := s.reclassifyBatch(ctx, cursor, ceiling, limit)
		if err != nil && ctx.Err() == nil {
			err = errors.Join(err, s.saveReclassification(ctx, "failed", cursor))
		}
		s.mu.Unlock()
		if err != nil || done {
			return err
		}
		cursor = next
		if err := c4bStep(ctx, "reclassify:checkpoint"); err != nil {
			return err
		}
	}
}

// Lock acquisition is cancellable even when another maintenance job is active.
func lockReclassification(ctx context.Context, tryLock func() bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if tryLock() {
		return nil
	}
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if tryLock() {
				return nil
			}
		}
	}
}

func (s *Store) beginReclassification(ctx context.Context) (reclassifyCursor, uint64, bool, error) {
	var cursor reclassifyCursor
	if s.db == nil {
		return cursor, 0, false, ErrClosed
	}
	job, found, err := s.db.Job(ctx, reclassifyJob)
	if err != nil {
		return cursor, 0, false, err
	}
	if found && job.State == "done" {
		return cursor, 0, true, nil
	}
	if err = s.requireLegacyImportDone(ctx); err != nil {
		return cursor, 0, false, err
	}
	if job.Detail != "" {
		if err = json.Unmarshal([]byte(job.Detail), &cursor); err != nil {
			return cursor, 0, false, fmt.Errorf("decode analytics reclassification checkpoint: %w", err)
		}
	}
	// Limit this invocation to rows already present. A restart takes a fresh
	// ceiling so it can replay an uncheckpointed replacement or a repriced row.
	return cursor, s.version.Load(), false, s.saveReclassification(ctx, "running", cursor)
}

func (s *Store) saveReclassification(ctx context.Context, state string, cursor reclassifyCursor) error {
	if s.db == nil {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	detail, err := json.Marshal(cursor)
	if err != nil {
		return err
	}
	return s.db.SetJob(synchronousWriteContext(ctx), reclassifyJob, state, string(detail))
}

// Read, replace and repair under the writer lock. Retention, rollup
// maintenance and native ingest can proceed between acknowledged batches.
func (s *Store) reclassifyBatch(ctx context.Context, cursor reclassifyCursor, ceiling uint64, limit int) (reclassifyCursor, bool, error) {
	if s.db == nil {
		return cursor, false, ErrClosed
	}
	events, err := s.reclassifyEvents(ctx, cursor, ceiling, limit)
	if err != nil {
		return cursor, false, err
	}
	if len(events) == 0 {
		return cursor, true, s.saveReclassification(ctx, "done", cursor)
	}
	if err = s.reclassifyProxyPatches(ctx, events); err != nil {
		return cursor, false, err
	}
	if err = s.writeReclassifiedEvents(ctx, events); err != nil {
		return cursor, false, err
	}
	if err = c4bStep(ctx, "reclassify:raw"); err != nil {
		return cursor, false, err
	}
	// Also inspect unchanged rows. A crash can leave their raw replacements
	// visible while the corresponding rollup generation still needs repair.
	if err = s.refreshReclassifiedRollups(ctx, events); err != nil {
		return cursor, false, err
	}
	next := events[len(events)-1].reclassifyCursor
	return next, false, s.saveReclassification(ctx, "running", next)
}

func (s *Store) reclassifyEvents(ctx context.Context, cursor reclassifyCursor, ceiling uint64, limit int) ([]reclassifyEvent, error) {
	statement := `SELECT requested_at_ns, attempt_id, proxy_request_id, ifNull(import_batch_id,''),
ifNull(error_class,''), event_json, toInt32(ifNull(proxy_status_code,0)), toInt32(ifNull(upstream_status_code,0)),
ifNull(upstream_error_body,''), ifNull(proxy_error,''), executor_type, ifNull(failure_hop,''),
upstream_sent_at_ns IS NOT NULL, proxy_status_code IS NOT NULL OR responded_at_ns IS NOT NULL
FROM ` + s.table("analytics_events") + " FINAL WHERE is_deleted=0 AND retained_generation=0 AND version<=? AND succeeded=0 AND (" + eventOutcomeSQL + ")='failed'"
	args := []any{ceiling}
	if cursor.ID != "" {
		statement += " AND requested_at_ns>=? AND (requested_at_ns,attempt_id)>(?,?)"
		args = append(args, cursor.At, cursor.At, cursor.ID)
	}
	rows, err := s.db.Conn().Query(ctx, statement+" ORDER BY requested_at_ns,attempt_id LIMIT ?", append(args, limit)...)
	if err != nil {
		return nil, fmt.Errorf("read failed analytics attempts: %w", err)
	}
	defer func() { _ = rows.Close() }()
	events := make([]reclassifyEvent, 0, limit)
	for rows.Next() {
		var event reclassifyEvent
		var status, upstreamStatus int32
		if err = rows.Scan(&event.At, &event.ID, &event.requestID, &event.owner, &event.class, &event.raw,
			&status, &upstreamStatus, &event.input.Body, &event.proxyError, &event.input.ExecutorType,
			&event.input.FailureHop, &event.input.UpstreamSent, &event.hasResponse); err != nil {
			return nil, err
		}
		event.input.Status = int(status)
		event.input.UpstreamStatus = int(upstreamStatus)
		events = append(events, event)
	}
	return events, rows.Err()
}

func (s *Store) reclassifyProxyPatches(ctx context.Context, events []reclassifyEvent) error {
	byID := make(map[string]*reclassifyEvent, len(events))
	var requests, attempts []string
	for i := range events {
		event := &events[i]
		if !event.hasResponse {
			byID[event.ID] = event
			requests = append(requests, event.requestID)
			attempts = append(attempts, event.ID)
		}
	}
	if len(attempts) == 0 {
		return nil
	}
	// The response patch applies only to the attempt IDs it recorded. Match
	// event reads by taking the earliest sequence and honoring inline fields.
	statement := `SELECT id, toInt32(tupleElement(patch,1)), tupleElement(patch,2)
FROM (SELECT id, argMin(tuple(status_code,error),sequence) AS patch FROM ` + s.table("analytics_outcomes") + `
ARRAY JOIN attempt_ids AS id WHERE proxy_request_id IN (?) AND id IN (?) GROUP BY id)`
	rows, err := s.db.Conn().Query(ctx, statement, requests, attempts)
	if err != nil {
		return fmt.Errorf("read analytics failure response patches: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id, message string
		var status int32
		if err = rows.Scan(&id, &status, &message); err != nil {
			return err
		}
		event := byID[id]
		event.input.Status = int(status)
		event.proxyError = message
	}
	return rows.Err()
}

// classify keeps classes from the current taxonomy. The collector saw the full
// error when it assigned them, while some stored rows retain only part of it.
func (e reclassifyEvent) classify() string {
	if strings.Contains(e.class, ".") {
		return e.class
	}
	input := e.input
	if strings.TrimSpace(input.Body) == "" {
		input.Body = e.proxyError
	}
	// The schema has no standalone error code. Structured provider messages
	// can carry it at error.code or code.
	if strings.HasPrefix(strings.TrimSpace(input.Body), "{") {
		doc := ojson.NewDocString(input.Body)
		input.Code = doc.Get("error.code").String()
		if input.Code == "" {
			input.Code = doc.Get("code").String()
		}
	}
	if strings.TrimSpace(input.Body) != "" || input.Status >= 400 || input.UpstreamStatus >= 400 ||
		input.FailureHop != "" || strings.EqualFold(input.ExecutorType, "auth-selection") {
		if class := failureclass.Classify(input); class != "" {
			return class
		}
	}
	return failureclass.Normalize(e.class)
}

func (s *Store) writeReclassifiedEvents(ctx context.Context, events []reclassifyEvent) error {
	updates, err := ext.NewTable("reclassified_events", ext.Column("at", "Int64"), ext.Column("id", "String"),
		ext.Column("class", "String"), ext.Column("payload", "String"))
	if err != nil {
		return err
	}
	var estimated int64
	for _, event := range events {
		if err = ctx.Err(); err != nil {
			return err
		}
		class := event.classify()
		if class == event.class {
			continue
		}
		if !strings.HasPrefix(strings.TrimSpace(event.raw), "{") || !ojson.Valid(event.raw) {
			return fmt.Errorf("invalid stored analytics event JSON")
		}
		doc := ojson.NewDocString(event.raw)
		if err = doc.Set("error_class", class); err != nil {
			return fmt.Errorf("update stored analytics failure class: %w", err)
		}
		payload := doc.String()
		if err = updates.Append(event.At, event.ID, class, payload); err != nil {
			return err
		}
		estimated += int64(max(1024, len(payload)))
	}
	if estimated == 0 {
		return nil
	}
	if err = s.checkQuota(ctx, estimated); err != nil {
		return err
	}
	start, end := events[0].At, events[len(events)-1].At
	if err = ctx.Err(); err != nil {
		return err
	}
	defer s.invalidateHistory(time.Unix(0, start), time.Unix(0, end).Add(time.Nanosecond))
	table := s.table("analytics_events")
	statement := "INSERT INTO " + table + `
SELECT e.* REPLACE(u.class AS error_class, u.payload AS event_json, toUInt64(?) AS version)
FROM (SELECT * FROM ` + table + ` FINAL WHERE is_deleted=0 AND requested_at_ns BETWEEN ? AND ?
AND (requested_at_ns,attempt_id) IN (SELECT at,id FROM reclassified_events)) AS e
INNER JOIN reclassified_events AS u ON e.requested_at_ns=u.at AND e.attempt_id=u.id`
	writeCtx := synchronousWriteContext(ch.Context(ctx, ch.WithExternalTable(updates)))
	if err = s.db.Conn().Exec(writeCtx, statement, s.nextVersion(), start, end); err != nil {
		return fmt.Errorf("write reclassified analytics attempts: %w", err)
	}
	s.reserveBudget(estimated)
	return nil
}
