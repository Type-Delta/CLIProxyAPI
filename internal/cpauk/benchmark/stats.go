package benchmark

import (
	"math"
	"slices"
	"sort"
	"time"
)

// Assessment statuses.
const (
	StatusCollecting = "collecting"
	StatusNormal     = "normal"
	// StatusWatch is a statistically likely fall smaller than the drop limit.
	StatusWatch = "watch"
	StatusDrop  = "drop"
)

// recentSets is how many of the latest sets are pooled and compared with all
// earlier ones, so one unlucky set cannot raise an alert by itself.
const recentSets = 2

const dropSignificance = 0.05

type Score struct {
	Passed int `json:"passed"`
	Graded int `json:"graded"`
}

func (s Score) rate() float64 {
	if s.Graded == 0 {
		return 0
	}
	return float64(s.Passed) / float64(s.Graded)
}

type Assessment struct {
	Status   string `json:"status"`
	Baseline *Score `json:"baseline"`
	Recent   *Score `json:"recent"`
	// ChangePercent is the relative change from the baseline pass rate.
	ChangePercent *float64 `json:"change_percent"`
	PValue        *float64 `json:"p_value"`
	// SetsNeeded is how many more sets the first comparison needs.
	SetsNeeded int `json:"sets_needed,omitempty"`
}

// assess compares the two latest scores with every earlier one. Scores must be
// oldest first and come from the same tasks.
func assess(scores []Score, dropPercent int) Assessment {
	if missing := recentSets + 1 - len(scores); missing > 0 {
		return Assessment{Status: StatusCollecting, SetsNeeded: missing}
	}
	split := len(scores) - recentSets
	var baseline, recent Score
	for index, score := range scores {
		pool := &baseline
		if index >= split {
			pool = &recent
		}
		pool.Passed += score.Passed
		pool.Graded += score.Graded
	}
	result := Assessment{Status: StatusNormal, Baseline: &baseline, Recent: &recent}
	if baseline.Passed == 0 || recent.Graded == 0 {
		return result
	}
	change := (recent.rate()/baseline.rate() - 1) * 100
	pValue := fisherLower(recent.Passed, recent.Graded, baseline.Passed, baseline.Graded)
	result.ChangePercent, result.PValue = &change, &pValue
	if pValue < dropSignificance {
		result.Status = StatusWatch
		if change <= -float64(dropPercent) {
			result.Status = StatusDrop
		}
	}
	return result
}

// fisherLower is the one-sided Fisher exact probability of seeing at most passed
// successes in the recent group if both groups share one pass rate.
func fisherLower(passed, graded, basePassed, baseGraded int) float64 {
	totalPassed, total := passed+basePassed, graded+baseGraded
	denominator := logChoose(total, graded)
	probability := 0.0
	for k := max(0, graded-(total-totalPassed)); k <= passed; k++ {
		probability += math.Exp(logChoose(totalPassed, k) + logChoose(total-totalPassed, graded-k) - denominator)
	}
	return min(1, probability)
}

func logChoose(n, k int) float64 {
	logFactorial := func(value int) float64 {
		result, _ := math.Lgamma(float64(value) + 1)
		return result
	}
	return logFactorial(n) - logFactorial(k) - logFactorial(n-k)
}

// CaseScore is one task's result within a set.
type CaseScore struct {
	Case string `json:"case"`
	Score
	Invalid int `json:"invalid"`
}

// TargetResult summarizes one target in one set.
type TargetResult struct {
	Target Target `json:"target"`
	Score
	Planned        int            `json:"planned"`
	Invalid        int            `json:"invalid"`
	InvalidReasons map[string]int `json:"invalid_reasons,omitempty"`
	CLIVersions    []string       `json:"cli_versions"`
	Cases          []CaseScore    `json:"cases"`
	// Averages cover scored attempts that have the measurement.
	MedianAgentMS      *int64   `json:"median_agent_ms"`
	AvgAgentMS         *int64   `json:"avg_agent_ms"`
	AvgCostUSD         *float64 `json:"avg_cost_usd"`
	AvgInputTokens     *float64 `json:"avg_input_tokens"`
	AvgCachedTokens    *float64 `json:"avg_cached_tokens"`
	AvgOutputTokens    *float64 `json:"avg_output_tokens"`
	AvgReasoningTokens *float64 `json:"avg_reasoning_tokens"`
	AvgTotalTokens     *float64 `json:"avg_total_tokens"`
	AvgRequests        *float64 `json:"avg_requests"`
	// Samples counts the scored attempts behind the averages, for pooling sets.
	Samples Samples `json:"samples"`
	// TotalCostUSD includes tries that were discarded and repeated.
	TotalCostUSD float64 `json:"total_cost_usd"`
	TotalTokens  int64   `json:"total_tokens"`
}

type Samples struct {
	Cost  int `json:"cost"`
	Time  int `json:"time"`
	Usage int `json:"usage"`
}

type SetResult struct {
	ID            string         `json:"id"`
	Trigger       string         `json:"trigger"`
	State         SetState       `json:"state"`
	Reason        string         `json:"reason,omitempty"`
	StartedAt     time.Time      `json:"started_at"`
	EndedAt       *time.Time     `json:"ended_at"`
	SuiteRevision string         `json:"suite_revision"`
	TaskCount     int            `json:"task_count"`
	Repeats       int            `json:"repeats"`
	Targets       []TargetResult `json:"targets"`
}

func summarizeSet(set *Set) SetResult {
	result := SetResult{ID: set.ID, Trigger: set.Trigger, State: set.State, Reason: set.Reason,
		StartedAt: set.StartedAt, SuiteRevision: set.SuiteRevision, TaskCount: set.TaskCount,
		Repeats: set.Repeats, Targets: make([]TargetResult, 0, len(set.Targets))}
	if !set.EndedAt.IsZero() {
		ended := set.EndedAt
		result.EndedAt = &ended
	}
	for _, target := range set.Targets {
		result.Targets = append(result.Targets, summarizeTarget(set, target))
	}
	return result
}

func summarizeTarget(set *Set, target Target) TargetResult {
	result := TargetResult{Target: target, CLIVersions: []string{}, Cases: []CaseScore{}}
	caseIndex := make(map[string]int)
	var durations []int64
	var usages []*Usage
	for index := range set.Attempts {
		attempt := &set.Attempts[index]
		if attempt.TargetID != target.ID {
			continue
		}
		result.Planned++
		result.TotalCostUSD += float64(attempt.costNanoUSD()) / 1e9
		for _, try := range append(attempt.Discarded[:len(attempt.Discarded):len(attempt.Discarded)], *attempt) {
			if try.Usage != nil {
				result.TotalTokens += try.Usage.TotalTokens
			}
		}
		position, seen := caseIndex[attempt.Case]
		if !seen {
			position = len(result.Cases)
			caseIndex[attempt.Case] = position
			result.Cases = append(result.Cases, CaseScore{Case: attempt.Case})
		}
		if attempt.State != AttemptDone {
			continue
		}
		if attempt.CLIVersion != "" && !slices.Contains(result.CLIVersions, attempt.CLIVersion) {
			result.CLIVersions = append(result.CLIVersions, attempt.CLIVersion)
		}
		if attempt.Outcome == OutcomeInvalid {
			result.Invalid++
			result.Cases[position].Invalid++
			if result.InvalidReasons == nil {
				result.InvalidReasons = make(map[string]int)
			}
			result.InvalidReasons[attempt.Reason]++
			continue
		}
		result.Graded++
		result.Cases[position].Graded++
		if attempt.Outcome == OutcomePass {
			result.Passed++
			result.Cases[position].Passed++
		}
		if attempt.AgentMS > 0 {
			durations = append(durations, attempt.AgentMS)
		}
		if attempt.Usage != nil && attempt.Usage.Requests > 0 {
			usages = append(usages, attempt.Usage)
		}
	}
	result.Samples = Samples{Time: len(durations), Usage: len(usages)}
	if len(durations) > 0 {
		sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
		median := (durations[(len(durations)-1)/2] + durations[len(durations)/2]) / 2
		var sum int64
		for _, duration := range durations {
			sum += duration
		}
		average := sum / int64(len(durations))
		result.MedianAgentMS, result.AvgAgentMS = &median, &average
	}
	mean := func(value func(*Usage) (float64, bool)) *float64 {
		sum, count := 0.0, 0
		for _, usage := range usages {
			if number, ok := value(usage); ok {
				sum += number
				count++
			}
		}
		if count == 0 {
			return nil
		}
		average := sum / float64(count)
		return &average
	}
	result.AvgCostUSD = mean(func(u *Usage) (float64, bool) {
		if u.CostNanoUSD == nil {
			return 0, false
		}
		result.Samples.Cost++
		return float64(*u.CostNanoUSD) / 1e9, true
	})
	result.AvgInputTokens = mean(func(u *Usage) (float64, bool) { return float64(u.InputTokens), true })
	result.AvgCachedTokens = mean(func(u *Usage) (float64, bool) { return float64(u.CachedTokens), true })
	result.AvgOutputTokens = mean(func(u *Usage) (float64, bool) { return float64(u.OutputTokens), true })
	result.AvgReasoningTokens = mean(func(u *Usage) (float64, bool) { return float64(u.ReasoningTokens), true })
	result.AvgTotalTokens = mean(func(u *Usage) (float64, bool) { return float64(u.TotalTokens), true })
	result.AvgRequests = mean(func(u *Usage) (float64, bool) { return float64(u.Requests), true })
	return result
}
