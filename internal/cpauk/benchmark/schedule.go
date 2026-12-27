package benchmark

import (
	"context"
	"slices"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	// waitLimit is how long a run without any startable task waits for quota or for
	// the runner's machine before the remaining tasks are skipped.
	waitLimit = 3 * time.Hour
	// skipAfter is how long a model without a usable credential and without a known
	// reset is waited for, so a restart or token refresh does not drop it.
	skipAfter = 2 * time.Minute

	maxCPUPercent = 60
	cpuWindow     = 10 * time.Minute
	// minMeasured is the shortest measurement a decision may rest on.
	minMeasured = time.Minute
	// unknownTaskMB must be free before a task when no task was ever measured.
	unknownTaskMB = 4096
	// peakHistory is how many earlier tries of the same task predict its memory.
	peakHistory = 10
)

// temporaryFailures are the failure classes that pass by themselves. Used-up quota is not
// one of them: another credential may serve the model at once, or CPA knows the reset.
var temporaryFailures = []string{"provider.overloaded", "provider.rate_limited", "provider.unavailable", "provider.timeout",
	"provider.connection", "cached.overloaded", "cached.rate_limited", "cached.other", "cpa.network"}

type modelState struct {
	info AvailabilityInfo
	// since is when the model was first seen unusable without a known reset.
	since time.Time
}

func (s *Service) availabilityLocked(ctx context.Context, set *Set, target Target) AvailabilityInfo {
	if s.options.Availability == nil {
		return AvailabilityInfo{State: Available}
	}
	return s.options.Availability(ctx, target.Model, &Policy{Providers: target.Providers, Excluded: set.Excluded})
}

// checkModelsLocked asks once per model with open tasks whether it can be used now.
func (s *Service) checkModelsLocked(ctx context.Context, set *Set, now time.Time) {
	previous := s.models
	s.models = make(map[string]*modelState)
	pending := make(map[string]struct{})
	for index := range set.Attempts {
		if set.Attempts[index].State == AttemptPending {
			pending[set.Attempts[index].TargetID] = struct{}{}
		}
	}
	for _, target := range set.Targets {
		key := target.modelKey()
		if _, open := pending[target.ID]; !open || s.models[key] != nil {
			continue
		}
		state := &modelState{info: s.availabilityLocked(ctx, set, target)}
		if retryAt := set.overloadedUntil(key); retryAt.After(now) {
			// CPA's own cooldown after an overload is much shorter.
			state.info.State, state.info.RetryAt = Unavailable, later(retryAt, state.info.RetryAt)
		}
		before := previous[key]
		if state.info.State == Unavailable && !state.info.RetryAt.After(now) {
			state.info.RetryAt, state.since = time.Time{}, now
			if before != nil && !before.since.IsZero() {
				state.since = before.since
			}
		}
		s.models[key] = state
		blocked, wasBlocked := state.info.State == Unavailable, before != nil && before.info.State == Unavailable
		switch {
		case blocked && !wasBlocked:
			s.eventLocked(Event{Kind: EventModelPostponed, TargetID: target.ID, RetryAt: optionalTime(state.info.RetryAt)})
		case !blocked && wasBlocked:
			s.eventLocked(Event{Kind: EventModelResumed, TargetID: target.ID})
		}
	}
	// A model whose last tasks are running keeps its providers, which name its group.
	for key, state := range previous {
		if s.models[key] == nil {
			s.models[key] = &modelState{info: AvailabilityInfo{State: Available, Providers: state.info.Providers}}
		}
	}
}

// overloadedUntil is when a model may be tried again after its provider was overloaded.
// A task that was scored since then shows that the provider is back.
func (s *Set) overloadedUntil(modelKey string) time.Time {
	var failed, retryAt, scored time.Time
	for index := range s.Attempts {
		attempt := &s.Attempts[index]
		if target := s.target(attempt.TargetID); target.modelKey() != modelKey {
			continue
		}
		if attempt.State == AttemptDone && attempt.Outcome != OutcomeInvalid {
			scored = later(scored, attempt.EndedAt)
		}
		for _, try := range attempt.Discarded {
			if !try.RetryAt.IsZero() {
				failed, retryAt = later(failed, try.EndedAt), later(retryAt, try.RetryAt)
			}
		}
	}
	if scored.After(failed) {
		return time.Time{}
	}
	return retryAt
}

// groupLocked names the providers whose quota the target uses.
func (s *Service) groupLocked(target Target) string {
	providers := target.Providers
	if state := s.models[target.modelKey()]; len(providers) == 0 && state != nil {
		providers = state.info.Providers
	}
	if len(providers) == 0 {
		return string(target.Harness)
	}
	return strings.Join(providers, ",")
}

// startTasksLocked hands out every task that may start now and reports whether the state
// changed. A runner that measures gets one task at a time, so each one's use is known
// before the next.
func (s *Service) startTasksLocked(ctx context.Context, set *Set, request PollRequest, response *PollResponse) bool {
	now := s.doc.Runner.LastSeenAt
	s.checkModelsLocked(ctx, set, now)
	dirty := false
	for {
		next, parallel := s.nextLocked(set, request, request.FreeSlots-len(response.Assignments), now)
		s.parallel = parallel
		if next == nil || parallel.Hold != "" {
			return s.waitLocked(set, next != nil, parallel, now) || dirty
		}
		target := set.target(next.TargetID)
		next.State, next.StartedAt = AttemptRunning, now
		next.Tries++
		response.Assignments = append(response.Assignments, Assignment{Lease: next.lease(set.ID), Case: next.Case,
			Harness: target.Harness, Model: target.Model, Effort: target.Effort, TimeoutSeconds: int(attemptTimeout / time.Second)})
		s.eventLocked(Event{Kind: EventTaskStarted, TargetID: next.TargetID, Case: next.Case})
		s.setWaitLocked(set, nil)
		dirty = true
		if request.MeasuresResources {
			// The new task has not been measured yet.
			s.parallel.Hold = HoldMeasuring
			if parallel.Running+1 >= set.Concurrency {
				s.parallel.Hold = HoldLimit
			}
			return true
		}
	}
}

// nextLocked picks the task to start next and says what holds it back. Providers share
// the slots evenly, so quota is used wherever it is available. Within one provider the
// order of the list decides.
func (s *Service) nextLocked(set *Set, request PollRequest, slots int, now time.Time) (*Attempt, Parallel) {
	var running []*Attempt
	first := make(map[string]*Attempt)
	load, busyModels, serialBusy := make(map[string]int), make(map[string]string), false
	for index := range set.Attempts {
		attempt := &set.Attempts[index]
		switch attempt.State {
		case AttemptRunning:
			target := set.target(attempt.TargetID)
			running = append(running, attempt)
			load[s.groupLocked(target)]++
			busyModels[strings.ToLower(target.Model)] = target.modelKey()
			serialBusy = serialBusy || !target.Harness.sendsSessionID()
		case AttemptPending:
			if first[attempt.TargetID] == nil {
				first[attempt.TargetID] = attempt
			}
		}
	}
	parallel := Parallel{Running: len(running), Limit: set.Concurrency}
	var next *Attempt
	least := 0
	held := make(map[string]bool)
	for _, target := range set.Targets {
		attempt := first[target.ID]
		if attempt == nil {
			continue
		}
		busy, sameModel := busyModels[strings.ToLower(target.Model)]
		switch state := s.models[target.modelKey()]; {
		case state.info.State != Available:
			held[HoldQuota] = true
		case sameModel && busy != target.modelKey():
			held[HoldDraining] = true
		case serialBusy && !target.Harness.sendsSessionID():
			held[HoldSerial] = true
		default:
			if count := load[s.groupLocked(target)]; next == nil || count < least {
				next, least = attempt, count
			}
		}
	}
	if next == nil {
		for _, hold := range []string{HoldSerial, HoldDraining, HoldQuota} {
			if held[hold] {
				parallel.Hold = hold
				break
			}
		}
		return nil, parallel
	}
	if request.MeasuresResources {
		s.admitLocked(set, next, running, request.ResourceError != "", now, &parallel)
	}
	if slots <= 0 || len(running) >= set.Concurrency {
		parallel.Hold = HoldLimit
	}
	return next, parallel
}

// admitLocked checks whether the runner's machine has room for one more task.
func (s *Service) admitLocked(set *Set, next *Attempt, running []*Attempt, failed bool, now time.Time, parallel *Parallel) {
	if failed {
		// Without measurements one task alone is still safe.
		if len(running) > 0 {
			parallel.Hold = HoldMeasuring
		}
		return
	}
	samples := s.live.samples
	if len(samples) == 0 || now.Sub(samples[len(samples)-1].At) > minMeasured {
		parallel.Hold = HoldMeasuring
		return
	}
	latest := samples[len(samples)-1]
	parallel.AvailableMB = latest.Host.MemoryAvailableMB
	if latest.Docker != nil {
		parallel.AvailableMB = min(parallel.AvailableMB, latest.Docker.MemoryAvailableMB)
	}
	measured := true
	var newest time.Time
	for _, attempt := range running {
		try := s.live.tries[attempt.lease(set.ID)]
		if try == nil || try.workingAt.IsZero() || now.Sub(try.workingAt) < minMeasured {
			measured = false
			continue
		}
		if try.workingAt.After(newest) {
			newest = try.workingAt
		}
		if peak, known := s.peakLocked(attempt.Case); known {
			// Leave what the running tasks may still grow to.
			parallel.AvailableMB -= max(0, peak-try.memoryMB)
		}
	}
	parallel.NeededMB = unknownTaskMB
	if peak, known := s.peakLocked(next.Case); known {
		parallel.NeededMB = peak + s.doc.Settings.TaskHeadroomMB
	}
	busy, covered := averageCPU(samples, now.Add(-cpuWindow))
	parallel.CPUPercent = busy
	if !newest.IsZero() {
		recent, _ := averageCPU(samples, newest)
		parallel.CPUPercent = max(busy, recent)
	}
	switch {
	case !measured || covered < minMeasured:
		parallel.Hold = HoldMeasuring
	case parallel.CPUPercent > maxCPUPercent:
		parallel.Hold = HoldCPU
	case parallel.AvailableMB < parallel.NeededMB:
		parallel.Hold = HoldMemory
	}
}

// averageCPU is how busy the busier of the host and its container machine was since
// start, and how much time the samples cover.
func averageCPU(samples []ResourceSample, start time.Time) (float64, time.Duration) {
	var host, docker float64
	count, machines := 0, 0
	var covered time.Duration
	for index := len(samples) - 1; index >= 0 && !samples[index].At.Before(start); index-- {
		sample := &samples[index]
		count++
		host += sample.Host.CPUPercent
		if sample.Docker != nil {
			machines++
			docker += sample.Docker.CPUPercent
		}
		covered = samples[len(samples)-1].At.Sub(sample.At)
	}
	if count == 0 {
		return 0, 0
	}
	busy := host / float64(count)
	if machines > 0 {
		busy = max(busy, docker/float64(machines))
	}
	return busy, covered
}

// peakLocked predicts a task's memory from its latest tries, or from the hungriest task
// ever measured. It reports false when nothing was measured yet.
func (s *Service) peakLocked(name string) (int64, bool) {
	var own, highest int64
	found := 0
	for position := len(s.doc.Sets) - 1; position >= 0 && found < peakHistory; position-- {
		attempts := s.doc.Sets[position].Attempts
		for index := len(attempts) - 1; index >= 0; index-- {
			tries := append(slices.Clone(attempts[index].Discarded), attempts[index])
			for _, try := range slices.Backward(tries) {
				if try.Resources == nil {
					continue
				}
				highest = max(highest, try.Resources.PeakMemoryMB)
				if try.Case == name && found < peakHistory {
					own = max(own, try.Resources.PeakMemoryMB)
					found++
				}
			}
		}
	}
	if own > 0 {
		return own, true
	}
	for _, try := range s.live.tries {
		highest = max(highest, try.peakMemoryMB)
	}
	return highest, highest > 0
}

func (s *Service) setWaitLocked(set *Set, wait *Wait) bool {
	if set.Wait == nil && wait == nil {
		return false
	}
	set.Wait = wait
	return true
}

// waitLocked keeps track of a run in which nothing runs and nothing may start, and
// skips tasks once waiting longer is pointless. It reports whether the state changed.
func (s *Service) waitLocked(set *Set, startable bool, parallel Parallel, now time.Time) bool {
	reason := ""
	switch {
	case parallel.Running > 0:
	case !startable && parallel.Hold == HoldQuota:
		reason = "quota"
	case parallel.Hold == HoldCPU || parallel.Hold == HoldMemory:
		reason = "host"
	case parallel.Hold == HoldMeasuring:
		// Too early to tell, so a wait that already began goes on.
		return false
	}
	if reason == "" {
		return s.setWaitLocked(set, nil)
	}
	changed := false
	if set.Wait == nil || set.Wait.Reason != reason {
		set.Wait = &Wait{Reason: reason, Since: now, Deadline: now.Add(waitLimit)}
		changed = true
	}
	expired := !now.Before(set.Wait.Deadline)
	if reason == "host" {
		if changed {
			s.eventLocked(Event{Kind: EventWaitingHost, Reason: parallel.Hold})
		}
		if expired {
			s.skipLocked(set, func(Target) string { return ReasonHostBusy }, now)
			changed = true
		}
		return changed
	}
	var retryAt time.Time
	hopeful := false
	for _, state := range s.models {
		switch reset := state.info.RetryAt; {
		case state.info.State == AvailableSoon:
			hopeful = true
		case state.info.State == Available:
		case reset.IsZero():
			hopeful = hopeful || now.Sub(later(state.since, set.Wait.Since)) < skipAfter
		default:
			hopeful = hopeful || !reset.After(set.Wait.Deadline)
			if retryAt.IsZero() || reset.Before(retryAt) {
				retryAt = reset
			}
		}
	}
	if known := optionalTime(retryAt); (known == nil) != (set.Wait.RetryAt == nil) || (known != nil && !known.Equal(*set.Wait.RetryAt)) {
		set.Wait.RetryAt = known
		changed = true
	}
	if expired || !hopeful {
		// While any model may still return, the others stay postponed with it.
		s.skipLocked(set, func(target Target) string {
			if state := s.models[target.modelKey()]; !expired && state != nil && state.info.RetryAt.IsZero() {
				return ReasonNoCredential
			}
			return ReasonQuotaExhausted
		}, now)
		return true
	}
	if changed && set.Wait.Since.Equal(now) {
		s.eventLocked(Event{Kind: EventWaitingQuota, RetryAt: set.Wait.RetryAt})
	}
	return changed
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// skipLocked gives up every task that has not started.
func (s *Service) skipLocked(set *Set, reasonFor func(Target) string, now time.Time) {
	for _, target := range set.Targets {
		reason, skipped := reasonFor(target), []*Attempt{}
		for index := range set.Attempts {
			if attempt := &set.Attempts[index]; attempt.TargetID == target.ID && attempt.State == AttemptPending {
				attempt.State, attempt.Outcome, attempt.Reason, attempt.EndedAt = AttemptDone, OutcomeInvalid, reason, now
				skipped = append(skipped, attempt)
			}
		}
		if len(skipped) == 0 {
			continue
		}
		log.WithFields(log.Fields{"target": target.ID, "reason": reason, "tasks": len(skipped)}).Warn("benchmark skipped tasks")
		s.eventLocked(Event{Kind: EventModelSkipped, TargetID: target.ID, Reason: reason})
		s.recordSkipLocked(set, skipped, now)
	}
	set.Wait = nil
	s.parallel.Hold = ""
	s.wakeUp()
}
