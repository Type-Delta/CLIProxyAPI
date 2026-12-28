package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
	log "github.com/sirupsen/logrus"
)

const (
	logMarker      = ".logs-uploaded"
	logHeadBytes   = 64 << 10
	maxTrajectory  = 8 << 20
	logRetry       = 5 * time.Second
	logSlowRetry   = 5 * time.Minute
	logRescan      = time.Minute
	truncationLine = "\n[benchmark runner omitted the middle of this file]\n"
)

var errLogRouteMissing = errors.New("CPA does not store benchmark logs")

type logUploader struct {
	client  *client
	workDir string
	wake    chan struct{}
	mu      sync.Mutex
	active  map[string]bool
	keys    map[string]string
}

func (u *logUploader) begin(id string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.active[id] = true
}

func (u *logUploader) finish(id, key string) {
	u.mu.Lock()
	delete(u.active, id)
	if key != "" {
		u.keys[id] = key
	}
	u.mu.Unlock()
	select {
	case u.wake <- struct{}{}:
	default:
	}
}

// run is independent of polling, task delivery and updater shutdown.
func (u *logUploader) run(ctx context.Context) {
	for backoff := logRetry; ctx.Err() == nil; {
		err := u.scan(ctx)
		delay := logRescan
		wake := u.wake
		switch {
		case ctx.Err() != nil:
			return
		case errors.Is(err, errLogRouteMissing):
			delay, wake = logSlowRetry, nil
		case err != nil:
			log.WithError(err).Warn("failed to upload benchmark logs")
			delay, wake = backoff, nil
			backoff = min(backoff*2, logSlowRetry)
		default:
			backoff = logRetry
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
		case <-timer.C:
		case <-wake:
		}
		timer.Stop()
	}
}

func (u *logUploader) scan(ctx context.Context) error {
	runs, err := os.OpenRoot(filepath.Join(u.workDir, "runs"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = runs.Close() }()
	u.mu.Lock()
	keys := maps.Clone(u.keys)
	u.mu.Unlock()
	entries, err := fs.ReadDir(runs.FS(), ".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		delete(keys, entry.Name())
	}
	u.mu.Lock()
	for id, key := range keys {
		if u.keys[id] == key {
			delete(u.keys, id)
		}
	}
	u.mu.Unlock()
	for _, entry := range entries {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		id := entry.Name()
		parts := strings.Split(id, "-")
		if !entry.IsDir() || len(parts) != 3 {
			continue
		}
		if _, errDate := time.Parse("20060102T150405Z", parts[0]); errDate != nil {
			continue
		}
		if _, errID := strconv.ParseUint(parts[1], 10, 32); errID != nil {
			continue
		}
		if _, errTry := strconv.ParseUint(parts[2], 10, 32); errTry != nil {
			continue
		}
		u.mu.Lock()
		active, key := u.active[id], u.keys[id]
		u.mu.Unlock()
		if active {
			continue
		}
		info, errInfo := entry.Info()
		if errInfo != nil {
			continue
		}
		dir, errOpen := runs.OpenRoot(id)
		if errOpen != nil {
			continue
		}
		if opened, errStat := dir.Stat("."); errStat != nil || !os.SameFile(info, opened) {
			_ = dir.Close()
			continue
		}
		errUpload := u.upload(ctx, dir, strings.Join(parts, ":"), key)
		_ = dir.Close()
		if errUpload != nil {
			return errUpload
		}
	}
	return nil
}

func (u *logUploader) upload(ctx context.Context, dir *os.Root, lease, key string) error {
	if info, err := dir.Lstat(logMarker); err == nil && info.Mode().IsRegular() {
		return nil
	}
	info, err := dir.Stat(".")
	if err != nil {
		return err
	}
	payload := buildLogUpload(dir, lease, u.workDir, key)
	// pruneRuns renames a folder before deleting it, so files may be missing.
	if current, errStat := os.Stat(filepath.Join(u.workDir, "runs", taskID(lease))); errStat != nil || !os.SameFile(info, current) {
		return nil
	}
	err = u.client.uploadLogs(ctx, payload)
	var response *postError
	if errors.As(err, &response) {
		switch response.status {
		case http.StatusConflict:
			// A previous runner may have stopped before reporting the result.
			// The next poll will reconcile the lease. Continue with other folders.
			return nil
		case http.StatusNotFound:
			return errLogRouteMissing
		case http.StatusGone, http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusUnsupportedMediaType, http.StatusUnprocessableEntity:
			log.WithFields(log.Fields{"lease": lease, "status": response.status}).Warn("CPA declined benchmark logs")
			err = nil
		}
	}
	if err != nil {
		return err
	}
	marker, err := dir.OpenFile(logMarker, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) || errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		// A local marker failure neither loses the logs nor blocks later folders.
		log.WithError(err).WithField("lease", lease).Warn("failed to mark benchmark logs")
		return nil
	}
	if errClose := marker.Close(); errClose != nil {
		log.WithError(errClose).Warn("failed to close benchmark log marker")
	}
	// The marker must not make an old folder look recent to pruneRuns.
	if errTime := dir.Chtimes(".", info.ModTime(), info.ModTime()); errTime != nil && !errors.Is(errTime, os.ErrNotExist) {
		log.WithError(errTime).Warn("failed to restore benchmark folder time")
	}
	u.mu.Lock()
	delete(u.keys, taskID(lease))
	u.mu.Unlock()
	return nil
}

func (c *client) uploadLogs(ctx context.Context, upload benchmark.LogUpload) error {
	data, err := json.Marshal(upload)
	if err != nil {
		return err
	}
	if len(data) > benchmark.MaxLogPayload || len(upload.Steps) > benchmark.MaxLogSteps {
		return &postError{status: http.StatusRequestEntityTooLarge}
	}
	var buffer bytes.Buffer
	writer := gzip.NewWriter(&buffer)
	_, errWrite := writer.Write(data)
	if err = errors.Join(errWrite, writer.Close()); err != nil {
		return err
	}
	if buffer.Len() > benchmark.MaxCompressedLogs {
		return &postError{status: http.StatusRequestEntityTooLarge}
	}
	return c.postBytes(ctx, "/v8/benchmark-runner/logs", buffer.Bytes(), "gzip", nil)
}

func buildLogUpload(dir *os.Root, lease string, redactions ...string) benchmark.LogUpload {
	var replacements []string
	overlap := 1024
	for _, value := range redactions {
		if value != "" {
			replacements = append(replacements, value, "<redacted>")
			encoded, _ := json.Marshal(value)
			overlap = max(overlap, len(encoded))
			if escaped := string(encoded[1 : len(encoded)-1]); escaped != value {
				replacements = append(replacements, escaped, "<redacted>")
			}
		}
	}
	replacer := strings.NewReplacer(replacements...)
	redact := func(text string) string {
		return secretPattern.ReplaceAllString(replacer.Replace(strings.ToValidUTF8(text, "?")), "<redacted>")
	}
	upload := benchmark.LogUpload{TryID: lease}
	paths := []string{"grading.log", "model.patch", "margin.log", "output/results.json"}
	instances := filepath.Join("output", "instances")
	if info, err := dir.Lstat(instances); err == nil && info.IsDir() {
		entries, _ := fs.ReadDir(dir.FS(), instances)
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			base := filepath.Join(instances, entry.Name())
			paths = append(paths, filepath.Join(base, "result.json"), filepath.Join(base, "run", "agent_server_control.log"),
				filepath.Join(base, "run", benchmark.TerminalLog), filepath.Join(base, "bootstrap", "agent_server_bootstrap.log"))
			if file, errOpen := openLogFile(dir, filepath.Join(base, "trajectory.json")); errOpen == nil {
				data, errRead := io.ReadAll(io.LimitReader(file, maxTrajectory+1))
				_ = file.Close()
				if errRead == nil && len(data) <= maxTrajectory && ojson.ValidBytes(data) {
					upload.Steps = trajectorySteps(ojson.GetBytes(data, "steps"), redact)
				}
			}
			break // Each try has one benchmark instance.
		}
	}
	for _, path := range paths {
		if artifact, err := readLogArtifact(dir, path, overlap, redact); err == nil {
			upload.Files = append(upload.Files, artifact)
		}
	}
	return upload
}

// openLogFile accepts only regular files along real directory paths. os.Root
// enforces the try boundary even if a path is replaced between checks.
func openLogFile(dir *os.Root, path string) (*os.File, error) {
	for parent := filepath.Dir(path); parent != "."; parent = filepath.Dir(parent) {
		if info, err := dir.Lstat(parent); err != nil || !info.IsDir() {
			return nil, fs.ErrNotExist
		}
	}
	info, err := dir.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return nil, fs.ErrNotExist
	}
	file, err := dir.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	if opened, errStat := file.Stat(); errStat != nil || !os.SameFile(info, opened) {
		_ = file.Close()
		return nil, fs.ErrNotExist
	}
	return file, nil
}

func readLogArtifact(dir *os.Root, path string, overlap int, redact func(string) string) (benchmark.LogFile, error) {
	name := filepath.Base(path)
	limit := benchmark.ArtifactLimit(name)
	file, err := openLogFile(dir, path)
	if err != nil {
		return benchmark.LogFile{}, err
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return benchmark.LogFile{}, err
	}
	size := info.Size()
	artifact := benchmark.LogFile{Name: name, Bytes: uint64(size)}
	tailBytes := limit - logHeadBytes - len(truncationLine)
	var first, last string
	if size <= int64(limit) {
		data, errRead := io.ReadAll(io.LimitReader(file, int64(limit)+1))
		if errRead != nil {
			return benchmark.LogFile{}, errRead
		}
		artifact.Content = redact(string(data))
		if len(artifact.Content) <= limit {
			return artifact, nil
		}
		first, last = artifact.Content, artifact.Content
	} else {
		// See across the cut points before redacting, so cutting inside a
		// credential or the work directory cannot expose a partial value.
		head, tail := make([]byte, min(int64(logHeadBytes+overlap), size)), make([]byte, min(int64(tailBytes+overlap), size))
		if _, err = file.ReadAt(head, 0); err != nil {
			return benchmark.LogFile{}, err
		}
		if _, err = file.ReadAt(tail, size-int64(len(tail))); err != nil {
			return benchmark.LogFile{}, err
		}
		first, last = redact(string(head)), redact(string(tail))
	}
	end := min(len(first), logHeadBytes)
	for end < len(first) && !utf8.RuneStart(first[end]) {
		end--
	}
	start := max(0, len(last)-tailBytes)
	for start < len(last) && !utf8.RuneStart(last[start]) {
		start++
	}
	artifact.Content = first[:end] + truncationLine + last[start:]
	artifact.Truncated = true
	return artifact, nil
}

func trajectorySteps(steps ojson.Result, redact func(string) string) []benchmark.LogStep {
	if !steps.IsArray() {
		return nil
	}
	outputs := make(map[string][]string)
	steps.ForEach(func(_, step ojson.Result) bool {
		if observations := step.Get("observation.results"); observations.IsArray() {
			observations.ForEach(func(_, result ojson.Result) bool {
				if id := logText(result.Get("source_call_id")); id != "" {
					outputs[id] = append(outputs[id], logText(result.Get("content")))
				}
				return true
			})
		}
		return true
	})
	var rows []benchmark.LogStep
	steps.ForEach(func(index, step ojson.Result) bool {
		row := benchmark.LogStep{Step: uint32(index.Uint()) + 1, Source: redact(logText(step.Get("source"))),
			Message: redact(logText(step.Get("message"))), Reasoning: redact(logText(step.Get("reasoning")))}
		if at, err := time.Parse(time.RFC3339Nano, logText(step.Get("timestamp"))); err == nil && at.Year() >= 1900 && at.Year() <= 2299 {
			row.At = &at
		}
		if calls := step.Get("tool_calls"); calls.IsArray() {
			calls.ForEach(func(callIndex, call ojson.Result) bool {
				id := logText(call.Get("tool_call_id"))
				row.Call = uint32(callIndex.Uint()) + 1
				row.ToolName = redact(logText(call.Get("function_name")))
				row.ToolCallID = redact(id)
				row.Arguments = redact(logText(call.Get("arguments")))
				row.Output = redact(strings.Join(outputs[id], "\n"))
				delete(outputs, id)
				rows = append(rows, row)
				row.Message, row.Reasoning = "", ""
				return true
			})
		}
		if row.Call == 0 {
			rows = append(rows, row)
		}
		return true
	})
	return rows
}

func logText(value ojson.Result) string {
	if value.Type == ojson.Null {
		return ""
	}
	return value.String()
}
