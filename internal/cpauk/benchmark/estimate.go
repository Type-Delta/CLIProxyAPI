package benchmark

import (
	"math"
	"slices"
	"time"
)

const (
	// estimateSets is how many earlier runs may tell how long a task takes.
	estimateSets = 10
	// historySets is how many of them count once they have the target.
	historySets = 3
	// ownTries is how many finished tasks make a target's own speed trustworthy.
	ownTries = 3
	// parallelTries is how many recent tasks show how many really run at once.
	parallelTries = 12
)

// taskSpeed is how long a task takes on average, and what that is based on.
type taskSpeed struct {
	average time.Duration
	basis   string
}

type durations struct {
	sum   time.Duration
	count int
}

func (d *durations) add(attempt *Attempt) {
	if attempt.State == AttemptDone && attempt.Outcome != OutcomeInvalid && attempt.EndedAt.After(attempt.StartedAt) {
		d.sum += attempt.EndedAt.Sub(attempt.StartedAt)
		d.count++
	}
}

// speedLocked predicts a target's task time from this run, then its earlier runs, then
// other models at the same effort, then anything measured.
func (s *Service) speedLocked(set *Set, target Target) (taskSpeed, bool) {
	total := func(set *Set, match func(Target) bool) durations {
		var found durations
		wanted := make(map[string]bool, len(set.Targets))
		for _, candidate := range set.Targets {
			wanted[candidate.ID] = match(candidate)
		}
		for index := range set.Attempts {
			if wanted[set.Attempts[index].TargetID] {
				found.add(&set.Attempts[index])
			}
		}
		return found
	}
	earlier := s.doc.Sets[max(0, len(s.doc.Sets)-estimateSets-1):]
	earlier = slices.DeleteFunc(slices.Clone(earlier), func(other *Set) bool { return other == set })
	past := func(match func(Target) bool) durations {
		var found durations
		for index, used := len(earlier)-1, 0; index >= 0 && used < historySets; index-- {
			if one := total(earlier[index], match); one.count > 0 {
				found.sum += one.sum
				found.count += one.count
				used++
			}
		}
		return found
	}
	same := func(other Target) bool { return other.ID == target.ID && other.Harness == target.Harness }
	sameEffort := func(other Target) bool { return other.Effort == target.Effort }
	every := func(Target) bool { return true }
	own := total(set, same)
	if own.count >= ownTries {
		return taskSpeed{own.sum / time.Duration(own.count), BasisCurrent}, true
	}
	for _, source := range []struct {
		find  func() durations
		basis string
	}{
		{func() durations { return past(same) }, BasisHistory},
		{func() durations { return own }, BasisCurrent},
		{func() durations { return total(set, sameEffort) }, BasisOthers},
		{func() durations { return past(sameEffort) }, BasisOthers},
		{func() durations { return total(set, every) }, BasisOthers},
		{func() durations { return past(every) }, BasisOthers},
	} {
		if found := source.find(); found.count > 0 {
			return taskSpeed{found.sum / time.Duration(found.count), source.basis}, true
		}
	}
	return taskSpeed{}, false
}

// parallelism is how many tasks really overlapped lately, or the limit until enough ran.
func parallelism(set *Set) int {
	var recent []*Attempt
	for index := range set.Attempts {
		attempt := &set.Attempts[index]
		if attempt.State == AttemptDone && !attempt.skipped() && attempt.EndedAt.After(attempt.StartedAt) {
			recent = append(recent, attempt)
		}
	}
	slices.SortFunc(recent, func(a, b *Attempt) int { return b.EndedAt.Compare(a.EndedAt) })
	// A CLI that runs one task at a time says nothing about the machine while it is alone.
	recent = slices.DeleteFunc(slices.Clone(recent), func(attempt *Attempt) bool {
		return !set.target(attempt.TargetID).Harness.sendsSessionID() && !slices.ContainsFunc(recent, func(other *Attempt) bool {
			return other != attempt && other.StartedAt.Before(attempt.EndedAt) && attempt.StartedAt.Before(other.EndedAt)
		})
	})
	recent = recent[:min(len(recent), parallelTries)]
	if len(recent) < parallelTries/2 {
		return set.Concurrency
	}
	// Overlapping tries join into one busy stretch, so waiting for quota is not counted.
	slices.SortFunc(recent, func(a, b *Attempt) int { return a.StartedAt.Compare(b.StartedAt) })
	var work, wall time.Duration
	var end time.Time
	for _, attempt := range recent {
		work += attempt.EndedAt.Sub(attempt.StartedAt)
		if start := later(attempt.StartedAt, end); attempt.EndedAt.After(start) {
			wall += attempt.EndedAt.Sub(start)
			end = attempt.EndedAt
		}
	}
	return min(max(int(math.Round(float64(work)/float64(wall))), 1), set.Concurrency)
}

// estimateLocked plays the rest of the run forward with the scheduler's own order and
// returns when each target and the whole run should finish. Unknown speeds give nil.
func (s *Service) estimateLocked(set *Set) (map[string]*Estimate, *Estimate) {
	type queue struct {
		target  Target
		group   string
		speed   taskSpeed
		pending int
		ready   time.Duration
		finish  time.Duration
		open    bool
	}
	type task struct {
		queue *queue
		end   time.Duration
	}
	const never = time.Duration(math.MaxInt64)
	now := s.options.Now().UTC()
	queues := make([]*queue, 0, len(set.Targets))
	byID := make(map[string]*queue, len(set.Targets))
	for _, target := range set.Targets {
		entry := &queue{target: target, group: s.groupLocked(target)}
		if state := s.models[target.modelKey()]; state != nil && state.info.State == Unavailable {
			entry.ready = never
			if state.info.RetryAt.After(now) {
				entry.ready = state.info.RetryAt.Sub(now)
			}
		}
		queues = append(queues, entry)
		byID[target.ID] = entry
	}
	var running []task
	for index := range set.Attempts {
		attempt := &set.Attempts[index]
		entry := byID[attempt.TargetID]
		if attempt.State == AttemptDone || entry == nil {
			continue
		}
		if !entry.open {
			speed, known := s.speedLocked(set, entry.target)
			if !known {
				return nil, nil
			}
			entry.open, entry.speed = true, speed
		}
		switch attempt.State {
		case AttemptPending:
			entry.pending++
		case AttemptRunning:
			// A task past its average still needs some time.
			left := max(entry.speed.average-now.Sub(attempt.StartedAt), entry.speed.average/10)
			running = append(running, task{entry, left})
			entry.finish = max(entry.finish, left)
		}
	}
	slots := max(parallelism(set), len(running))
	clock := time.Duration(0)
	for {
		for len(running) < slots {
			load, serial := make(map[string]int), false
			for _, busy := range running {
				load[busy.queue.group]++
				serial = serial || !busy.queue.target.Harness.sendsSessionID()
			}
			var next *queue
			for _, entry := range queues {
				if entry.pending == 0 || entry.ready > clock || (serial && !entry.target.Harness.sendsSessionID()) {
					continue
				}
				if next == nil || load[entry.group] < load[next.group] {
					next = entry
				}
			}
			if next == nil {
				break
			}
			next.pending--
			running = append(running, task{next, clock + next.speed.average})
			next.finish = max(next.finish, clock+next.speed.average)
		}
		if len(running) > 0 {
			slices.SortFunc(running, func(a, b task) int { return int(a.end - b.end) })
			clock = running[0].end
			running = running[1:]
			continue
		}
		// Nothing runs: jump to the next quota reset, or skip what is left like waitLocked.
		wake, deadline := never, clock+waitLimit
		if set.Wait != nil && clock == 0 {
			deadline = set.Wait.Deadline.Sub(now)
		}
		for _, entry := range queues {
			if entry.pending > 0 {
				wake = min(wake, entry.ready)
			}
		}
		if wake == never || wake > deadline {
			break
		}
		clock = max(clock, wake)
	}
	estimates := make(map[string]*Estimate)
	var whole *Estimate
	for _, entry := range queues {
		// A target that will be skipped has no time to finish.
		if !entry.open || (entry.pending > 0 && entry.finish == 0) {
			continue
		}
		seconds := max(int64(entry.finish/time.Second), 1)
		estimate := &Estimate{RemainingSeconds: seconds, FinishAt: now.Add(time.Duration(seconds) * time.Second), Basis: entry.speed.basis}
		estimates[entry.target.ID] = estimate
		if whole == nil {
			copied := *estimate
			whole = &copied
			continue
		}
		if whole.Basis != estimate.Basis {
			whole.Basis = BasisMixed
		}
		if estimate.RemainingSeconds > whole.RemainingSeconds {
			whole.RemainingSeconds, whole.FinishAt = estimate.RemainingSeconds, estimate.FinishAt
		}
	}
	return estimates, whole
}
