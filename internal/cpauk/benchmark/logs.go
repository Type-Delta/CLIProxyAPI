package benchmark

import (
	"slices"
	"time"
)

// LogQuery filters log rows. Empty fields match everything.
type LogQuery struct {
	SetID    string
	TargetID string
	// Result is a final outcome, "running", "stopped", "skipped" or "retried".
	Result   string
	Page     int
	PageSize int
}

// LogEntry is one try of one task, or a target's skipped tasks, which have no case.
type LogEntry struct {
	ID      string `json:"id"`
	SetID   string `json:"set_id"`
	Trigger string `json:"trigger"`
	Target  Target `json:"target"`
	Case    string `json:"case"`
	Repeat  int    `json:"repeat"`
	Try     int    `json:"try"`
	Result  string `json:"result"`
	Reason  string `json:"reason,omitempty"`
	// Postponed: quota ran out, so this try did not count.
	Postponed    bool           `json:"postponed"`
	Detail       string         `json:"detail,omitempty"`
	Resources    *TaskResources `json:"resources"`
	HasTelemetry bool           `json:"has_telemetry"`
	Retried      bool           `json:"retried"`
	CLIVersion   string         `json:"cli_version"`
	SessionID    string         `json:"session_id"`
	StartedAt    time.Time      `json:"started_at"`
	EndedAt      *time.Time     `json:"ended_at"`
	AgentMS      int64          `json:"agent_ms"`
	Usage        *Usage         `json:"usage"`
	// Scan is nil when the transcript was not checked.
	Scan *Scan `json:"scan"`
}

type LogTotals struct {
	CostUSD  float64 `json:"cost_usd"`
	Tokens   int64   `json:"tokens"`
	Requests int64   `json:"requests"`
	Passed   int     `json:"passed"`
	Failed   int     `json:"failed"`
	Invalid  int     `json:"invalid"`
}

type LogPage struct {
	Entries []LogEntry `json:"entries"`
	Total   int        `json:"total"`
	// Totals covers every matching row, not only this page.
	Totals LogTotals `json:"totals"`
}

// Logs lists every started try, newest first, including discarded ones. Tasks skipped
// without a try share one entry per target and reason.
func (s *Service) Logs(query LogQuery) LogPage {
	s.mu.Lock()
	defer s.mu.Unlock()
	matches := make([]LogEntry, 0)
	for position, set := range s.doc.Sets {
		recorded := position >= len(s.doc.Sets)-telemetrySets
		if query.SetID != "" && set.ID != query.SetID {
			continue
		}
		skipped := make(map[string]struct{})
		for index := range set.Attempts {
			attempt := &set.Attempts[index]
			if query.TargetID != "" && attempt.TargetID != query.TargetID {
				continue
			}
			for discarded := range attempt.Discarded {
				entry := logEntry(set, &attempt.Discarded[discarded], recorded)
				entry.Retried = true
				if query.matches(entry) {
					matches = append(matches, entry)
				}
			}
			if attempt.State == AttemptPending {
				continue
			}
			if attempt.skipped() {
				if _, listed := skipped[attempt.logID(set.ID)]; listed {
					continue
				}
				skipped[attempt.logID(set.ID)] = struct{}{}
			}
			if entry := logEntry(set, attempt, recorded); query.matches(entry) {
				matches = append(matches, entry)
			}
		}
	}
	slices.SortStableFunc(matches, func(a, b LogEntry) int { return b.StartedAt.Compare(a.StartedAt) })
	page := LogPage{Total: len(matches)}
	for index := range matches {
		entry := &matches[index]
		switch entry.Result {
		case string(OutcomePass):
			page.Totals.Passed++
		case string(OutcomeFail):
			page.Totals.Failed++
		case string(OutcomeInvalid):
			page.Totals.Invalid++
		}
		if entry.Usage != nil {
			page.Totals.Tokens += entry.Usage.TotalTokens
			page.Totals.Requests += entry.Usage.Requests
			if entry.Usage.CostNanoUSD != nil {
				page.Totals.CostUSD += float64(*entry.Usage.CostNanoUSD) / 1e9
			}
		}
	}
	start := min((max(query.Page, 1)-1)*query.PageSize, len(matches))
	page.Entries = matches[start:min(start+query.PageSize, len(matches))]
	return page
}

func (q LogQuery) matches(entry LogEntry) bool {
	switch q.Result {
	case "":
		return true
	case "retried":
		return entry.Retried
	case "flagged":
		return entry.Scan != nil && len(entry.Scan.Findings) > 0
	default:
		return entry.Result == q.Result
	}
}

func logEntry(set *Set, attempt *Attempt, recorded bool) LogEntry {
	result := string(attempt.Outcome)
	if attempt.State != AttemptDone {
		result = "running"
		if set.State != SetRunning {
			result = "stopped"
		}
	}
	if attempt.skipped() {
		return LogEntry{ID: attempt.logID(set.ID), SetID: set.ID, Trigger: set.Trigger,
			Target: set.target(attempt.TargetID), Result: "skipped", Reason: attempt.Reason,
			StartedAt: attempt.EndedAt, EndedAt: optionalTime(attempt.EndedAt), HasTelemetry: attempt.Recorded && recorded}
	}
	return LogEntry{ID: attempt.lease(set.ID), SetID: set.ID, Trigger: set.Trigger, Target: set.target(attempt.TargetID),
		Case: attempt.Case, Repeat: attempt.Repeat, Try: attempt.Tries, Result: result, Reason: attempt.Reason,
		CLIVersion: attempt.CLIVersion, SessionID: attempt.SessionID, StartedAt: attempt.StartedAt,
		EndedAt: optionalTime(attempt.EndedAt), AgentMS: attempt.AgentMS, Usage: attempt.Usage, Postponed: attempt.Postponed,
		Detail: attempt.Detail, Resources: attempt.Resources, HasTelemetry: attempt.Recorded && recorded, Scan: attempt.Scan}
}
