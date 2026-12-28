// Package benchmark schedules coding benchmarks against models served by CPA and
// keeps their scores. A separate runner executes the tasks: it polls for work,
// calls the models with a short-lived client key and reports each result back.
package benchmark

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// Harness names the official CLI a model is tested with.
type Harness string

const (
	HarnessClaude      Harness = "claude-code"
	HarnessCodex       Harness = "codex"
	HarnessAntigravity Harness = "antigravity-cli"
)

// HarnessForModel picks the vendor's own CLI. Models without one run in Codex.
func HarnessForModel(model string) Harness {
	name := strings.ToLower(model)
	switch {
	case strings.Contains(name, "claude"):
		return HarnessClaude
	case strings.Contains(name, "gemini"):
		return HarnessAntigravity
	default:
		return HarnessCodex
	}
}

// Efforts lists the reasoning levels a target may use, weakest first.
var Efforts = []string{"low", "medium", "high", "xhigh", "max"}

// Target is one model and effort to score, with the providers that may serve it.
type Target struct {
	ID    string `json:"id"`
	Model string `json:"model"`
	// Providers restricts credential selection. Empty lets CPA choose.
	Providers []string `json:"providers,omitempty"`
	Effort    string   `json:"effort"`
	Harness   Harness  `json:"harness"`
}

// modelKey is shared by every effort of one model with the same provider choice.
func (t Target) modelKey() string { return targetID(t.Model, t.Providers, "") }

// requestModel is the model name the CLI asks CPA for. Antigravity puts the effort in
// it, and CPA keeps quota limits under that name.
func (t Target) requestModel() string {
	if t.Harness == HarnessAntigravity {
		return t.Model + "-" + t.Effort
	}
	return t.Model
}

// quotaKey is shared by the targets that ask CPA for the same model and providers.
func (t Target) quotaKey() string { return targetID(t.requestModel(), t.Providers, "") }

func targetID(model string, providers []string, effort string) string {
	if len(providers) == 0 {
		return model + "@" + effort
	}
	return strings.Join(providers, ",") + "/" + model + "@" + effort
}

// ModelEntry is one configured model. Each of its efforts is a separate target.
type ModelEntry struct {
	Model     string   `json:"model"`
	Providers []string `json:"providers"`
	Efforts   []string `json:"efforts"`
	Harness   Harness  `json:"harness"`
	// Scheduled entries run on the schedule. Others run only on demand.
	Scheduled bool `json:"scheduled"`
}

func (e ModelEntry) targets() []Target {
	targets := make([]Target, 0, len(e.Efforts))
	for _, effort := range e.Efforts {
		targets = append(targets, Target{ID: targetID(e.Model, e.Providers, effort), Model: e.Model,
			Providers: e.Providers, Effort: effort, Harness: e.Harness})
	}
	return targets
}

// normalize sorts providers and efforts, so their order never starts a new history.
func (e *ModelEntry) normalize() error {
	e.Model = strings.TrimSpace(e.Model)
	if e.Model == "" {
		return fmt.Errorf("model is required")
	}
	providers := make([]string, 0, len(e.Providers))
	for _, provider := range e.Providers {
		if provider = strings.ToLower(strings.TrimSpace(provider)); provider != "" {
			providers = append(providers, provider)
		}
	}
	slices.Sort(providers)
	e.Providers = slices.Compact(providers)
	efforts := make([]string, 0, len(e.Efforts))
	for _, effort := range e.Efforts {
		effort = strings.ToLower(strings.TrimSpace(effort))
		if !slices.Contains(Efforts, effort) {
			return fmt.Errorf("unsupported effort %q", effort)
		}
		efforts = append(efforts, effort)
	}
	if len(efforts) == 0 {
		return fmt.Errorf("%s needs at least one effort", e.Model)
	}
	slices.SortFunc(efforts, func(a, b string) int { return slices.Index(Efforts, a) - slices.Index(Efforts, b) })
	e.Efforts = slices.Compact(efforts)
	e.Harness = HarnessForModel(e.Model)
	return nil
}

// Settings is the operator's benchmark configuration.
type Settings struct {
	Models []ModelEntry `json:"models"`
	// IntervalDays is the number of days between scheduled sets.
	IntervalDays int `json:"interval_days"`
	// StartTime is the local HH:MM a scheduled set starts at.
	StartTime string `json:"start_time"`
	TimeZone  string `json:"time_zone"`
	// TaskCount tasks run Repeats times each for every target.
	TaskCount int `json:"task_count"`
	Repeats   int `json:"repeats"`
	// Concurrency is the most tasks that may run at once. Fewer run while the
	// runner's machine is busy or short of memory.
	Concurrency int `json:"concurrency"`
	// TaskHeadroomMB stays free on top of the memory the next task is expected to use.
	TaskHeadroomMB int64 `json:"task_headroom_mb"`
	// ExcludedCredentials lists credential IDs the benchmark must not use.
	ExcludedCredentials []string `json:"excluded_credentials"`
	// DropPercent is the relative fall in pass rate reported as a drop.
	DropPercent int `json:"drop_percent"`
	// MaxCostUSD stops a set once its known cost passes it. Zero means no limit.
	MaxCostUSD float64 `json:"max_cost_usd"`
}

// MaxTaskCount limits how many tasks of the suite a run may use.
const MaxTaskCount = 50

func defaultSettings() Settings {
	return Settings{Models: []ModelEntry{}, IntervalDays: 7, StartTime: "02:00", TimeZone: "UTC",
		TaskCount: 8, Repeats: 3, Concurrency: 2, TaskHeadroomMB: 2048, ExcludedCredentials: []string{}, DropPercent: 30}
}

func (s *Settings) normalize() error {
	seen := make(map[string]struct{})
	models := make([]ModelEntry, 0, len(s.Models))
	for _, entry := range s.Models {
		if err := entry.normalize(); err != nil {
			return err
		}
		for _, target := range entry.targets() {
			if _, duplicate := seen[target.ID]; duplicate {
				return fmt.Errorf("%s is listed twice", target.ID)
			}
			seen[target.ID] = struct{}{}
		}
		models = append(models, entry)
	}
	s.Models = models
	if s.IntervalDays < 1 || s.IntervalDays > 90 {
		return fmt.Errorf("interval_days must be between 1 and 90")
	}
	if _, err := time.Parse("15:04", s.StartTime); err != nil {
		return fmt.Errorf("start_time must use HH:MM")
	}
	if s.TimeZone == "" {
		return fmt.Errorf("time_zone is required")
	}
	if _, err := time.LoadLocation(s.TimeZone); err != nil {
		return fmt.Errorf("unknown time zone %q", s.TimeZone)
	}
	if s.TaskCount < 1 || s.TaskCount > MaxTaskCount {
		return fmt.Errorf("task_count must be between 1 and %d", MaxTaskCount)
	}
	if s.Repeats < 1 || s.Repeats > 10 {
		return fmt.Errorf("repeats must be between 1 and 10")
	}
	if s.Concurrency < 1 || s.Concurrency > 8 {
		return fmt.Errorf("concurrency must be between 1 and 8")
	}
	if s.TaskHeadroomMB < 0 || s.TaskHeadroomMB > 16384 {
		return fmt.Errorf("task_headroom_mb must be between 0 and 16384")
	}
	if s.DropPercent < 5 || s.DropPercent > 90 {
		return fmt.Errorf("drop_percent must be between 5 and 90")
	}
	if !(s.MaxCostUSD >= 0 && s.MaxCostUSD <= 100_000) {
		return fmt.Errorf("max_cost_usd must be between 0 and 100000")
	}
	excluded := make([]string, 0, len(s.ExcludedCredentials))
	for _, id := range s.ExcludedCredentials {
		if id = strings.TrimSpace(id); id != "" && !slices.Contains(excluded, id) {
			excluded = append(excluded, id)
		}
	}
	s.ExcludedCredentials = excluded
	return nil
}

// targets lists what a run covers; scheduledOnly leaves out on-demand entries.
func (s Settings) targets(scheduledOnly bool) []Target {
	targets := []Target{}
	for _, entry := range s.Models {
		if entry.Scheduled || !scheduledOnly {
			targets = append(targets, entry.targets()...)
		}
	}
	return targets
}

// nextOccurrence returns the first configured start time strictly after now that
// is at least minDays calendar days after from.
func (s Settings) nextOccurrence(now, from time.Time, minDays int) time.Time {
	location, err := time.LoadLocation(s.TimeZone)
	if err != nil {
		location = time.UTC
	}
	clock, err := time.Parse("15:04", s.StartTime)
	if err != nil {
		return time.Time{}
	}
	day := from.In(location)
	for offset := minDays; ; offset++ {
		next := time.Date(day.Year(), day.Month(), day.Day()+offset, clock.Hour(), clock.Minute(), 0, 0, location)
		if next.After(now) {
			return next.UTC()
		}
	}
}

type SetState string

const (
	SetRunning   SetState = "running"
	SetCompleted SetState = "completed"
	SetCancelled SetState = "cancelled"
	SetFailed    SetState = "failed"
)

type AttemptState string

const (
	AttemptPending AttemptState = "pending"
	AttemptRunning AttemptState = "running"
	// AttemptSettling has a runner result and waits for CPA's usage records.
	AttemptSettling AttemptState = "settling"
	AttemptDone     AttemptState = "done"
)

type Outcome string

const (
	OutcomePass Outcome = "pass"
	OutcomeFail Outcome = "fail"
	// OutcomeInvalid means the task did not finish for a reason unrelated to the
	// model's answer. It is counted separately and never scored.
	OutcomeInvalid Outcome = "invalid"
)

// Reasons an attempt is invalid.
const (
	ReasonProviderError = "provider_error"
	ReasonRunnerError   = "runner_error"
	ReasonTimeout       = "timeout"
	ReasonNoRequests    = "no_requests"
	ReasonRunnerLost    = "runner_lost"
	// ReasonNoCredential marks tasks skipped because no credential could serve the model.
	ReasonNoCredential = "no_credential"
	// ReasonQuotaExhausted marks tasks skipped because quota did not return in time.
	ReasonQuotaExhausted = "quota_exhausted"
	// ReasonHostBusy marks tasks skipped because the runner's machine stayed too busy.
	ReasonHostBusy = "host_busy"
)

// Usage is what CPA recorded for one attempt's session.
type Usage struct {
	Requests        int64  `json:"requests"`
	InputTokens     int64  `json:"input_tokens"`
	CachedTokens    int64  `json:"cached_tokens"`
	OutputTokens    int64  `json:"output_tokens"`
	ReasoningTokens int64  `json:"reasoning_tokens"`
	TotalTokens     int64  `json:"total_tokens"`
	CostNanoUSD     *int64 `json:"cost_nano_usd"`
	FailedRequests  int64  `json:"failed_requests"`
	// Models and CredentialIDs list what CPA actually used, in first-use order.
	Models        []string `json:"models,omitempty"`
	CredentialIDs []string `json:"credential_ids,omitempty"`
	// LastRequestFailed is true when the session's final upstream request failed.
	LastRequestFailed bool `json:"last_request_failed,omitempty"`
	// LastFailure is the failure class of that request.
	LastFailure string `json:"last_failure,omitempty"`
}

type Attempt struct {
	ID       int          `json:"id"`
	TargetID string       `json:"target_id"`
	Case     string       `json:"case"`
	Repeat   int          `json:"repeat"`
	State    AttemptState `json:"state"`
	Outcome  Outcome      `json:"outcome,omitempty"`
	Reason   string       `json:"reason,omitempty"`
	// Postponed: quota ran out or the provider was overloaded, so this try does not count against maxTries.
	Postponed bool `json:"postponed,omitempty"`
	// Interrupted: CPA restarted during this try, so a timeout may not be the model's fault.
	Interrupted bool `json:"interrupted,omitempty"`
	// Recorded: a full telemetry record was kept for this try.
	Recorded   bool           `json:"recorded,omitempty"`
	Tries      int            `json:"tries"`
	SessionID  string         `json:"session_id,omitempty"`
	CLIVersion string         `json:"cli_version,omitempty"`
	StartedAt  time.Time      `json:"started_at,omitzero"`
	EndedAt    time.Time      `json:"ended_at,omitzero"`
	AgentMS    int64          `json:"agent_ms,omitempty"`
	Detail     string         `json:"detail,omitempty"`
	Resources  *TaskResources `json:"resources,omitempty"`
	Usage      *Usage         `json:"usage,omitempty"`
	// Scan is nil when the runner could not check the transcript.
	Scan *Scan `json:"scan,omitempty"`
	// Discarded holds earlier invalid tries, oldest first.
	Discarded []Attempt `json:"discarded,omitempty"`
}

// skipped reports whether the task was given up before a try could start.
func (a *Attempt) skipped() bool {
	return a.Reason == ReasonNoCredential || a.Reason == ReasonQuotaExhausted || a.Reason == ReasonHostBusy
}

// logID names the attempt's row in the logs. Skipped tasks share one row.
func (a *Attempt) logID(setID string) string {
	if a.skipped() {
		return setID + ":skipped:" + a.Reason + ":" + a.TargetID
	}
	return a.lease(setID)
}

func (a *Attempt) lease(setID string) string {
	return fmt.Sprintf("%s:%d:%d", setID, a.ID, a.Tries)
}

// Set is one scheduled or manual run over a group of targets.
type Set struct {
	ID            string    `json:"id"`
	Trigger       string    `json:"trigger"`
	State         SetState  `json:"state"`
	Reason        string    `json:"reason,omitempty"`
	StartedAt     time.Time `json:"started_at"`
	EndedAt       time.Time `json:"ended_at,omitzero"`
	SuiteRevision string    `json:"suite_revision"`
	TaskCount     int       `json:"task_count"`
	Repeats       int       `json:"repeats"`
	Concurrency   int       `json:"concurrency"`
	Excluded      []string  `json:"excluded_credentials,omitempty"`
	MaxCostUSD    float64   `json:"max_cost_usd,omitempty"`
	Wait          *Wait     `json:"wait,omitempty"`
	Targets       []Target  `json:"targets"`
	Attempts      []Attempt `json:"attempts"`
}

func (s *Set) target(id string) Target {
	for _, target := range s.Targets {
		if target.ID == id {
			return target
		}
	}
	return Target{}
}

func (s *Set) costNanoUSD() int64 {
	var total int64
	for index := range s.Attempts {
		total += s.Attempts[index].costNanoUSD()
	}
	return total
}

func (a *Attempt) costNanoUSD() int64 {
	var total int64
	for index := range a.Discarded {
		total += a.Discarded[index].costNanoUSD()
	}
	if a.Usage != nil && a.Usage.CostNanoUSD != nil {
		total += *a.Usage.CostNanoUSD
	}
	return total
}

// Runner is the paired machine that executes tasks.
type Runner struct {
	TokenHash     string    `json:"token_hash,omitempty"`
	CreatedAt     time.Time `json:"created_at,omitzero"`
	LastSeenAt    time.Time `json:"last_seen_at,omitzero"`
	Host          string    `json:"host,omitempty"`
	Version       string    `json:"version,omitempty"`
	SuiteRevision string    `json:"suite_revision,omitempty"`
	Cases         []string  `json:"cases,omitempty"`
	// CaseTitles says what each task asks for, by case name.
	CaseTitles map[string]string `json:"case_titles,omitempty"`
	// SelfUpdates is false for runners that an operator has to replace.
	SelfUpdates    bool          `json:"self_updates,omitempty"`
	Update         *RunnerUpdate `json:"update,omitempty"`
	UpdateAttempts int           `json:"update_attempts,omitempty"`
}
