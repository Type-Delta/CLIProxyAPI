package benchmark

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
)

const (
	MaxCompressedLogs = 8 << 20
	MaxLogPayload     = 32 << 20
	MaxLogSteps       = 50000
	MaxArtifactBytes  = 1 << 20
	MaxTerminalBytes  = 256 << 10
	TerminalLog       = "agent_server_pty.log"
)

var (
	ErrLogTooLarge = errors.New("benchmark log payload is too large")
	ErrUnknownTry  = errors.New("benchmark try is unknown")
	ErrTryRunning  = errors.New("benchmark try is still running")
	ErrLogStore    = errors.New("benchmark log storage is unavailable")
	ErrNoLogStore  = errors.New("benchmark logs need ClickHouse")
)

// LogUpload carries the normalized trajectory and bounded artifacts for one lease.
type LogUpload struct {
	TryID string    `json:"try_id"`
	Steps []LogStep `json:"steps"`
	Files []LogFile `json:"files"`
}

type LogStep struct {
	Step       uint32     `json:"step"`
	Call       uint32     `json:"call"`
	At         *time.Time `json:"at,omitempty"`
	Source     string     `json:"source,omitempty"`
	Message    string     `json:"message,omitempty"`
	Reasoning  string     `json:"reasoning,omitempty"`
	ToolName   string     `json:"tool_name,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
	Arguments  string     `json:"arguments,omitempty"`
	Output     string     `json:"output,omitempty"`
}

type LogFile struct {
	Name      string `json:"name"`
	Content   string `json:"content"`
	Bytes     uint64 `json:"bytes"`
	Truncated bool   `json:"truncated"`
}

func ArtifactLimit(name string) int {
	switch name {
	case TerminalLog:
		return MaxTerminalBytes
	case "grading.log", "model.patch", "margin.log", "results.json", "result.json",
		"agent_server_control.log", "agent_server_bootstrap.log":
		return MaxArtifactBytes
	default:
		return 0
	}
}

// StoreRunnerLogs validates and stores a gzip-compressed upload for a known lease.
func (s *Service) StoreRunnerLogs(ctx context.Context, body io.Reader) error {
	// Fail fast if another upload is writing. A retry cannot race a replacement
	// even if the first runner's HTTP request timed out.
	if s.archive != nil {
		select {
		case s.archive.upload <- struct{}{}:
			defer func() { <-s.archive.upload }()
		default:
			return ErrLogStore
		}
	}
	compressed, err := io.ReadAll(io.LimitReader(body, MaxCompressedLogs+1))
	if len(compressed) > MaxCompressedLogs {
		return ErrLogTooLarge
	}
	if err != nil {
		return ErrInvalid
	}
	reader, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return ErrInvalid
	}
	defer func() { _ = reader.Close() }()
	data, err := io.ReadAll(io.LimitReader(reader, MaxLogPayload+1))
	if len(data) > MaxLogPayload {
		return ErrLogTooLarge
	}
	// Bound the number of decoded structs as well as the wire size. A small
	// array of empty JSON objects can otherwise expand far beyond the body limit.
	var wire struct {
		TryID string          `json:"try_id"`
		Steps json.RawMessage `json:"steps"`
		Files json.RawMessage `json:"files"`
	}
	if err != nil || json.Unmarshal(data, &wire) != nil {
		return ErrInvalid
	}
	setID, err := s.logUploadSet(wire.TryID)
	if err != nil {
		return err
	}
	upload := LogUpload{TryID: wire.TryID}
	if !decodeLogArray(wire.Steps, MaxLogSteps, &upload.Steps) ||
		!decodeLogArray(wire.Files, 8, &upload.Files) {
		return ErrInvalid
	}
	seen := make(map[string]bool, len(upload.Files))
	for _, file := range upload.Files {
		if limit := ArtifactLimit(file.Name); limit == 0 || len(file.Content) > limit || seen[file.Name] {
			return ErrInvalid
		}
		seen[file.Name] = true
	}
	for i, step := range upload.Steps {
		if step.Step == 0 || (step.At != nil && (step.At.Year() < 1900 || step.At.Year() > 2299)) {
			return ErrInvalid
		}
		if i > 0 {
			prev := upload.Steps[i-1]
			if step.Step < prev.Step || (step.Step == prev.Step && (prev.Call == 0 || step.Call <= prev.Call)) {
				return ErrInvalid
			}
		}
	}
	if s.archive == nil {
		return ErrNoLogStore
	}
	if err = s.archive.replaceLogs(ctx, setID, upload, data); err != nil {
		return fmt.Errorf("%w: %v", ErrLogStore, err)
	}
	return nil
}

func decodeLogArray(raw json.RawMessage, limit int, target any) bool {
	if len(raw) == 0 {
		return true
	}
	value := ojson.ParseBytes(raw)
	if value.Type == ojson.Null {
		return true
	}
	if !value.IsArray() {
		return false
	}
	count := 0
	value.ForEach(func(_, _ ojson.Result) bool {
		count++
		return count <= limit
	})
	return count <= limit && json.Unmarshal(raw, target) == nil
}

func (s *Service) logUploadSet(lease string) (string, error) {
	setID, rest, _ := strings.Cut(lease, ":")
	idText, _, _ := strings.Cut(rest, ":")
	id, err := strconv.Atoi(idText)
	if err != nil {
		return "", ErrUnknownTry
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	pos := slices.IndexFunc(s.doc.Sets, func(set *Set) bool { return set.ID == setID })
	if pos < 0 || id < 0 || id >= len(s.doc.Sets[pos].Attempts) {
		return "", ErrUnknownTry
	}
	set := s.doc.Sets[pos]
	attempt := &set.Attempts[id]
	if attempt.Tries > 0 && !attempt.skipped() && attempt.State != AttemptPending && attempt.lease(setID) == lease {
		if attempt.State == AttemptRunning && set.State == SetRunning {
			return "", ErrTryRunning
		}
		return setID, nil
	}
	for _, discarded := range attempt.Discarded {
		if discarded.lease(setID) == lease {
			return setID, nil
		}
	}
	return "", ErrUnknownTry
}
