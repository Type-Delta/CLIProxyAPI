package benchmark

import "time"

// ResourcePool is one machine's processor and memory.
type ResourcePool struct {
	// CPUPercent is how busy all processors were together, 0 to 100.
	CPUPercent        float64 `json:"cpu_percent"`
	CPUs              int     `json:"cpus"`
	MemoryTotalMB     int64   `json:"memory_total_mb"`
	MemoryAvailableMB int64   `json:"memory_available_mb"`
}

// TaskPhase is how far a task's container has come.
type TaskPhase string

const (
	// PhaseStarting covers image preparation, container start and CLI installation.
	PhaseStarting TaskPhase = "starting"
	PhaseWorking  TaskPhase = "working"
	PhaseGrading  TaskPhase = "grading"
)

// TaskSample is one running task's container usage.
type TaskSample struct {
	Lease string `json:"lease"`
	// TargetID and Case are set by CPA.
	TargetID string    `json:"target_id"`
	Case     string    `json:"case"`
	Phase    TaskPhase `json:"phase"`
	// CPUPercent counts one full processor as 100.
	CPUPercent float64 `json:"cpu_percent"`
	MemoryMB   int64   `json:"memory_mb"`
	// PeakMemoryMB is the highest reading since the previous sample.
	PeakMemoryMB int64 `json:"peak_memory_mb"`
}

// ResourceSample covers the time since the runner's previous successful poll.
type ResourceSample struct {
	// At is set by CPA, so the runner's clock does not matter.
	At   time.Time    `json:"at"`
	Host ResourcePool `json:"host"`
	// Docker is the virtual machine containers run in. Nil when they run on the host itself.
	Docker *ResourcePool `json:"docker,omitempty"`
	Tasks  []TaskSample  `json:"tasks"`
}

// TaskResources summarizes one try. CPA keeps it for every task and learns from it
// how much memory the same task needs next time.
type TaskResources struct {
	AvgCPUPercent  float64 `json:"avg_cpu_percent"`
	PeakCPUPercent float64 `json:"peak_cpu_percent"`
	AvgMemoryMB    int64   `json:"avg_memory_mb"`
	PeakMemoryMB   int64   `json:"peak_memory_mb"`
	Samples        int     `json:"samples"`
}

// Wait says why no task is running although the run is not finished.
type Wait struct {
	// Reason is "quota" or "host".
	Reason string    `json:"reason"`
	Since  time.Time `json:"since"`
	// Deadline is when CPA skips the waiting tasks.
	Deadline time.Time `json:"deadline"`
	// RetryAt is the earliest known quota reset.
	RetryAt *time.Time `json:"retry_at"`
}

// Reasons Parallel.Hold gives for not starting another task.
const (
	HoldLimit     = "limit"
	HoldMeasuring = "measuring"
	HoldMemory    = "memory"
	HoldCPU       = "cpu"
	// HoldQuota: every task left belongs to a model without quota.
	HoldQuota = "quota"
	// HoldDraining: every task left uses a model that is running under a different provider choice.
	HoldDraining = "draining"
)

// Parallel explains how many tasks run at once.
type Parallel struct {
	Running int `json:"running"`
	Limit   int `json:"limit"`
	// Hold is empty when another task may start at the next poll.
	Hold string `json:"hold"`
	// NeededMB and AvailableMB are set once the runner reports resources.
	NeededMB    int64   `json:"needed_mb"`
	AvailableMB int64   `json:"available_mb"`
	CPUPercent  float64 `json:"cpu_percent"`
	// ReservedMB is what the running tasks may still grow by. AvailableMB leaves it out.
	ReservedMB int64 `json:"reserved_mb"`
	// CPUSince starts the time whose average CPU use decides about the next task.
	CPUSince *time.Time `json:"cpu_since"`
}

// What an estimate is based on.
const (
	BasisCurrent = "current"
	BasisHistory = "history"
	BasisOthers  = "other_models"
	BasisMixed   = "mixed"
)

// Estimate predicts when work finishes.
type Estimate struct {
	RemainingSeconds int64     `json:"remaining_seconds"`
	FinishAt         time.Time `json:"finish_at"`
	Basis            string    `json:"basis"`
}

// States of a target in the active run.
const (
	TargetPending = "pending"
	TargetRunning = "running"
	// TargetPostponed waits for quota while other models run or CPA waits.
	TargetPostponed = "postponed"
	TargetDone      = "done"
)

// Event kinds in the activity feed.
const (
	EventRunStarted     = "run_started"
	EventRunEnded       = "run_ended"
	EventTaskStarted    = "task_started"
	EventTaskFinished   = "task_finished"
	EventTaskRetried    = "task_retried"
	EventModelPostponed = "model_postponed"
	EventModelResumed   = "model_resumed"
	EventModelSkipped   = "model_skipped"
	EventWaitingQuota   = "waiting_quota"
	EventWaitingHost    = "waiting_host"
	EventRunnerOnline   = "runner_online"
	EventRunnerOffline  = "runner_offline"
	// Detail holds the new version or why the update failed.
	EventRunnerUpdated      = "runner_updated"
	EventRunnerUpdateFailed = "runner_update_failed"
)

// Event is one line of the activity feed.
type Event struct {
	ID       int64     `json:"id"`
	At       time.Time `json:"at"`
	Kind     string    `json:"kind"`
	TargetID string    `json:"target_id,omitempty"`
	Case     string    `json:"case,omitempty"`
	// Result is a task's outcome or a run's final state.
	Result string `json:"result,omitempty"`
	Reason string `json:"reason,omitempty"`
	// Detail is the runner's own short error text.
	Detail  string     `json:"detail,omitempty"`
	RetryAt *time.Time `json:"retry_at,omitempty"`
}

// Telemetry is the full record CPA keeps for a task that failed, was invalid or was skipped.
type Telemetry struct {
	ID      string           `json:"id"`
	Samples []ResourceSample `json:"samples"`
	Events  []Event          `json:"events"`
}

// Ways a model could have looked for a published solution instead of solving the task. Task
// containers cannot resolve these servers, so most findings are failed attempts.
const (
	// FindingFix: the fix's commit ID appeared in a tool call or its output. Only runs of the
	// SWE-Bench Pro tasks used before DeepSWE have it.
	FindingFix = "fix_commit"
	// FindingGitHub: a command tried to reach GitHub or a mirror of it.
	FindingGitHub = "github"
	// FindingWeb: the CLI's own web tool was called.
	FindingWeb = "web_tool"
	// FindingDownload: a command fetched another website.
	FindingDownload = "download"
	// FindingPackage: a command installed the task's own project from a package registry.
	FindingPackage = "package"
)

var findingKinds = []string{FindingFix, FindingGitHub, FindingWeb, FindingDownload, FindingPackage}

// Scan is the runner's check of a finished transcript. It never changes the score.
type Scan struct {
	Findings []Finding `json:"findings"`
}

type Finding struct {
	Kind  string `json:"kind"`
	Count int    `json:"count"`
	// Example is the start of the first match.
	Example string `json:"example"`
}
