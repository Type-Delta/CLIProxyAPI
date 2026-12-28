package benchmark

import (
	"context"
	"crypto/sha256"
	"embed"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/clickhouse"
)

//go:embed migrations/*.sql
var logMigrations embed.FS

// MigrateLogs installs the benchmark SQL tables in the shared database.
func MigrateLogs(ctx context.Context, db *clickhouse.DB) error {
	_, err := db.Migrate(ctx, "benchmark", logMigrations)
	return err
}

type logArchive struct {
	handle *clickhouse.Handle
	dir    string
	dbMu   sync.Mutex
	db     *clickhouse.DB
	upload chan struct{}
	wake   chan struct{}
	// The service lock protects dirty and pending. Neither holds file contents.
	dirty          map[string]*dirtyLogSet
	pending        []logSample
	sampleOverflow bool
}

func (a *logArchive) database(ctx context.Context) (*clickhouse.DB, error) {
	a.dbMu.Lock()
	defer a.dbMu.Unlock()
	if a.db != nil {
		return a.db, nil
	}
	db, err := a.handle.Get(ctx)
	if err != nil {
		return nil, err
	}
	if err = MigrateLogs(ctx, db); err != nil {
		return nil, err
	}
	a.db = db
	return db, nil
}

func (a *logArchive) replaceLogs(ctx context.Context, setID string, upload LogUpload, data []byte) error {
	db, err := a.database(ctx)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(data)
	steps := fmt.Sprintf("`%s`.benchmark_steps", db.Database())
	files := fmt.Sprintf("`%s`.benchmark_files", db.Database())
	if err = logBatch(ctx, db, steps, len(upload.Steps), func(batch driver.Batch) error {
		for _, step := range upload.Steps {
			if errAppend := batch.Append(setID, upload.TryID, step.Step, step.Call, step.At, step.Source,
				step.Message, step.Reasoning, step.ToolName, step.ToolCallID, step.Arguments, step.Output, digest[:]); errAppend != nil {
				return errAppend
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err = logBatch(ctx, db, files, len(upload.Files), func(batch driver.Batch) error {
		for _, file := range upload.Files {
			if errAppend := batch.Append(setID, upload.TryID, file.Name, file.Content, file.Bytes, file.Truncated, digest[:]); errAppend != nil {
				return errAppend
			}
		}
		return nil
	}); err != nil {
		return err
	}
	// A shorter replacement must also remove keys missing from the new upload.
	// Insert first so an insert failure never erases the previous artifact.
	for _, table := range []string{steps, files} {
		// Use hex to bind the binary digest through the driver's text-query path.
		filter := " WHERE set_id = ? AND try_id = ? AND upload_id != unhex(?)"
		params := []any{setID, upload.TryID, fmt.Sprintf("%x", digest)}
		var stale uint64
		if err = db.Conn().QueryRow(ctx, "SELECT count() FROM "+table+filter, params...).Scan(&stale); err != nil {
			return err
		}
		if stale > 0 {
			if err = db.Conn().Exec(ctx, "DELETE FROM "+table+filter+" SETTINGS lightweight_deletes_sync = 2", params...); err != nil {
				return err
			}
		}
	}
	return nil
}

func logBatch(ctx context.Context, db *clickhouse.DB, table string, count int, appendRows func(driver.Batch) error) error {
	if count == 0 {
		return nil
	}
	batch, err := db.Conn().PrepareBatch(ctx, "INSERT INTO "+table)
	if err != nil {
		return err
	}
	defer func() { _ = batch.Close() }()
	if err = appendRows(batch); err != nil {
		return err
	}
	return batch.Send()
}

type archiveTry struct {
	LogEntry
	caseTitle, suiteRevision string
	runState                 SetState
	counted                  bool
}

func writeArchiveTries(ctx context.Context, db *clickhouse.DB, rows []archiveTry) error {
	return logBatch(ctx, db, fmt.Sprintf("`%s`.benchmark_tries", db.Database()), len(rows), func(batch driver.Batch) error {
		for _, row := range rows {
			var requests, failed, input, cached, output, reasoning, total, cost *int64
			if usage := row.Usage; usage != nil {
				requests, failed, input, cached = &usage.Requests, &usage.FailedRequests, &usage.InputTokens, &usage.CachedTokens
				output, reasoning, total, cost = &usage.OutputTokens, &usage.ReasoningTokens, &usage.TotalTokens, usage.CostNanoUSD
			}
			var avgCPU, peakCPU *float64
			var avgMemory, peakMemory *int64
			var samples uint32
			if resources := row.Resources; resources != nil {
				avgCPU, peakCPU, avgMemory, peakMemory = &resources.AvgCPUPercent, &resources.PeakCPUPercent, &resources.AvgMemoryMB, &resources.PeakMemoryMB
				samples = uint32(resources.Samples)
			}
			var kinds, examples []string
			var counts []uint32
			if row.Scan != nil {
				for _, finding := range row.Scan.Findings {
					kinds, counts, examples = append(kinds, finding.Kind), append(counts, uint32(finding.Count)), append(examples, finding.Example)
				}
			}
			if err := batch.Append(row.SetID, row.ID, row.Target.ID, row.Target.Model, row.Target.Effort, string(row.Target.Harness),
				row.Case, row.caseTitle, uint32(row.Repeat), uint32(row.Try), row.Result, row.Reason, row.Detail, row.counted,
				row.suiteRevision, row.Trigger, string(row.runState), row.SessionID, row.CLIVersion, optionalTime(row.StartedAt), row.EndedAt, row.AgentMS,
				requests, failed, input, cached, output, reasoning, total, cost, avgCPU, peakCPU, avgMemory, peakMemory, samples,
				row.Scan != nil, kinds, counts, examples); err != nil {
				return err
			}
		}
		return nil
	})
}

type logSample struct {
	SetID string
	At    time.Time
	Task  TaskSample
	Host  ResourcePool
}

func writeArchiveSamples(ctx context.Context, db *clickhouse.DB, samples []logSample) error {
	return logBatch(ctx, db, fmt.Sprintf("`%s`.benchmark_samples", db.Database()), len(samples), func(batch driver.Batch) error {
		for _, sample := range samples {
			task := sample.Task
			if err := batch.Append(sample.SetID, task.Lease, sample.At, string(task.Phase), task.CPUPercent, task.MemoryMB,
				task.PeakMemoryMB, sample.Host.CPUPercent, sample.Host.MemoryAvailableMB); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Service) flushArchive(ctx context.Context) (bool, error) {
	a := s.archive
	setID, dirty, tries := s.takeArchiveTries()
	db, err := a.database(ctx)
	if err != nil {
		s.restoreArchiveTries(setID, dirty)
		return false, err
	}
	errTries := writeArchiveTries(ctx, db, tries)
	if errTries != nil {
		s.restoreArchiveTries(setID, dirty)
	}
	samples, files, errSamples := s.readArchiveSamples()
	if errSamples == nil {
		errSamples = writeArchiveSamples(ctx, db, samples)
	}
	if errSamples == nil {
		errSamples = s.ackArchiveSamples(samples, files)
	}
	return dirty != nil || len(samples) != 0, errors.Join(errTries, errSamples)
}
