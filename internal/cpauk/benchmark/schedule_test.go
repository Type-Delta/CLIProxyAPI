package benchmark

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// bench drives a service like a runner does, with a controlled machine and quota.
type bench struct {
	*testing.T
	service *Service
	clock   *fakeClock
	path    string
	setID   string
	running []string
	quota   map[string]AvailabilityInfo
	// usage is what CPA recorded for the next settled tasks.
	usage Usage
	// measure adds resource samples to every poll.
	measure bool
	host    ResourcePool
	docker  *ResourcePool
	phase   TaskPhase
	taskMB  int64
	failing string
}

func newBench(t *testing.T, concurrency int, models ...ModelEntry) *bench {
	t.Helper()
	b := &bench{T: t, quota: map[string]AvailabilityInfo{}, usage: Usage{Requests: 1}, phase: PhaseWorking, taskMB: 300,
		host: ResourcePool{CPUPercent: 20, CPUs: 12, MemoryTotalMB: 32768, MemoryAvailableMB: 24000}}
	b.service, b.clock, b.path = newTestService(t, func(context.Context, UsageQuery) (Usage, error) { return b.usage, nil })
	b.service.options.Availability = func(_ context.Context, model string, _ *Policy) AvailabilityInfo { return b.quota[model] }
	settings := testSettings()
	settings.Models, settings.Concurrency = models, concurrency
	if err := b.service.UpdateSettings(settings); err != nil {
		t.Fatal(err)
	}
	poll(t, b.service, "", nil, 0)
	if err := b.service.Start(nil); err != nil {
		t.Fatal(err)
	}
	return b
}

func entry(model string, efforts ...string) ModelEntry {
	return ModelEntry{Model: model, Efforts: efforts}
}

// poll sends one heartbeat and returns the models that started.
func (b *bench) poll() []string {
	b.Helper()
	request := PollRequest{Host: "box", Version: "1", SuiteRevision: "rev", Cases: []string{"a", "b", "c"},
		SetID: b.setID, Running: b.running, FreeSlots: 8 - len(b.running), MeasuresResources: b.measure, ResourceError: b.failing}
	if b.measure && b.failing == "" {
		sample := &ResourceSample{Host: b.host, Docker: b.docker}
		for _, lease := range b.running {
			sample.Tasks = append(sample.Tasks, TaskSample{Lease: lease, Phase: b.phase, CPUPercent: 50, MemoryMB: b.taskMB, PeakMemoryMB: b.taskMB})
		}
		request.Resources = sample
	}
	response, err := b.service.Poll(context.Background(), request)
	if err != nil {
		b.Fatal(err)
	}
	b.setID = response.SetID
	started := []string{}
	for _, assignment := range response.Assignments {
		b.running = append(b.running, assignment.Lease)
		started = append(started, assignment.Model)
	}
	return started
}

// pollFor sends heartbeats every ten seconds and returns every model that started.
func (b *bench) pollFor(d time.Duration) []string {
	b.Helper()
	started := []string{}
	for end := b.clock.now.Add(d); b.clock.now.Before(end); {
		b.clock.advance(10 * time.Second)
		started = append(started, b.poll()...)
	}
	return started
}

// finish reports the oldest running task and settles it.
func (b *bench) finish(outcome Outcome) string {
	b.Helper()
	lease := b.running[0]
	b.running = slices.Clone(b.running[1:])
	if err := b.service.Report(Report{Lease: lease, Outcome: outcome, SessionID: "codex:1", Detail: "why"}); err != nil {
		b.Fatal(err)
	}
	b.clock.advance(settleDelay)
	b.service.settle(context.Background())
	return lease
}

func (b *bench) active() *ActiveSet {
	b.Helper()
	b.service.advance()
	active := b.service.Status().Active
	if active == nil {
		b.Fatal("the run ended")
	}
	return active
}

func (b *bench) want(what string, got []string, want ...string) {
	b.Helper()
	if !slices.Equal(got, want) {
		b.Fatalf("%s: started %v, want %v", what, got, want)
	}
}

func (b *bench) kinds() string {
	var kinds []string
	for _, event := range b.service.live.events {
		kinds = append(kinds, event.Kind)
	}
	return strings.Join(kinds, " ")
}

func TestProvidersRunAtTheSameTime(t *testing.T) {
	b := newBench(t, 4, entry("gpt-6.2-sol", "medium", "high"), entry("gpt-6.1-terra", "high"), entry("claude-opus-5-6", "high"),
		entry("gemini-4-neon", "medium", "high"), entry("deepseek-v4.1-flash", "high"))
	for model, provider := range map[string]string{"gpt-6.2-sol": "codex", "gpt-6.1-terra": "codex", "claude-opus-5-6": "claude",
		"gemini-4-neon-medium": "antigravity", "gemini-4-neon-high": "antigravity", "deepseek-v4.1-flash": "opencode-go"} {
		b.quota[model] = AvailabilityInfo{Providers: []string{provider}}
	}
	b.want("one task per provider", b.poll(), "gpt-6.2-sol", "claude-opus-5-6", "gemini-4-neon", "deepseek-v4.1-flash")
	if hold := b.active().Parallel.Hold; hold != HoldLimit {
		t.Fatalf("hold = %q", hold)
	}
	b.finish(OutcomePass)
	b.want("the idle provider comes first", b.poll(), "gpt-6.2-sol")
	states := map[string]string{}
	for _, progress := range b.active().Targets {
		states[progress.Target.ID] = progress.State
	}
	if states["gpt-6.2-sol@medium"] != TargetRunning || states["gpt-6.2-sol@high"] != TargetPending || states["gemini-4-neon@medium"] != TargetRunning {
		t.Fatalf("states = %v", states)
	}
}

func TestAntigravityTasksRunTogether(t *testing.T) {
	b := newBench(t, 8, entry("gemini-4-neon", "medium"), entry("gpt-6.2-sol", "high"))
	b.want("start", b.poll(), "gemini-4-neon", "gpt-6.2-sol", "gemini-4-neon", "gpt-6.2-sol")
}

func TestSameModelWithDifferentProvidersNeverOverlaps(t *testing.T) {
	b := newBench(t, 8, ModelEntry{Model: "claude-opus-5-6", Providers: []string{"claude"}, Efforts: []string{"high"}},
		ModelEntry{Model: "claude-opus-5-6", Providers: []string{"kiro"}, Efforts: []string{"high"}})
	b.want("first provider", b.poll(), "claude-opus-5-6", "claude-opus-5-6")
	if policy := b.service.Policy("claude-opus-5-6"); policy.Allows("kiro", "x") || b.active().Parallel.Hold != HoldDraining {
		t.Fatalf("policy = %+v, hold = %q", policy, b.active().Parallel.Hold)
	}
	if b.service.Policy("claude-haiku-5-5").Allows("kiro", "x") {
		t.Fatal("a helper model must stay on the running provider")
	}
	b.finish(OutcomePass)
	b.finish(OutcomePass)
	b.want("second provider", b.poll(), "claude-opus-5-6", "claude-opus-5-6")
	if b.service.Policy("claude-opus-5-6").Allows("claude", "x") {
		t.Fatal("the policy must follow the running target")
	}
}

func TestPolicyMatchesAntigravityModelNames(t *testing.T) {
	b := newBench(t, 8, ModelEntry{Model: "gemini-4-neon", Providers: []string{"antigravity"}, Efforts: []string{"high"}}, entry("gpt-6.2-sol", "high"))
	b.poll()
	if b.service.Policy("gemini-4-neon-high").Allows("codex", "x") || !b.service.Policy("gpt-6.2-sol").Allows("codex", "x") {
		t.Fatal("the effort in the name must not lose the provider limit")
	}
}

func TestQuotaPostponesAndResumes(t *testing.T) {
	b := newBench(t, 1, entry("gpt-6.2-sol", "high"), entry("claude-opus-5-6", "high"))
	b.want("start", b.poll(), "gpt-6.2-sol")
	reset := b.clock.now.Add(30 * time.Minute)
	b.quota["gpt-6.2-sol"] = AvailabilityInfo{State: Unavailable, RetryAt: reset}
	b.usage = Usage{Requests: 5, LastRequestFailed: true}
	b.finish(OutcomeFail)
	b.usage = Usage{Requests: 1}
	b.want("another model goes on", b.poll(), "claude-opus-5-6")
	progress := b.active().Targets[0]
	if progress.State != TargetPostponed || progress.RetryAt == nil || !progress.RetryAt.Equal(reset) || progress.Done != 0 {
		t.Fatalf("progress = %+v", progress)
	}
	log := b.service.Logs(LogQuery{Result: "retried", Page: 1, PageSize: 10})
	if log.Total != 1 || !log.Entries[0].Postponed || log.Entries[0].Reason != ReasonProviderError || log.Entries[0].Detail != "why" {
		t.Fatalf("log = %+v", log)
	}
	b.quota["gpt-6.2-sol"] = AvailabilityInfo{}
	b.finish(OutcomePass)
	b.want("the first model comes back", b.poll(), "gpt-6.2-sol")
	if kinds := b.kinds(); !strings.Contains(kinds, EventModelPostponed) || !strings.Contains(kinds, EventModelResumed) {
		t.Fatalf("events = %s", kinds)
	}
}

func TestAntigravityQuotaIsCheckedPerEffort(t *testing.T) {
	b := newBench(t, 1, ModelEntry{Model: "gemini-4-neon", Providers: []string{"antigravity"}, Efforts: []string{"medium", "high"}})
	b.quota["gemini-4-neon-medium"] = AvailabilityInfo{State: Unavailable, RetryAt: b.clock.now.Add(time.Hour)}
	b.want("the effort with quota", b.poll(), "gemini-4-neon")
	if targets := b.active().Targets; targets[0].State != TargetPostponed || targets[1].Running != 1 {
		t.Fatalf("targets = %+v", targets)
	}
}

func TestQuotaFailureNeverCountsAgainstTheTask(t *testing.T) {
	for _, failure := range []string{"provider.quota_exhausted", "cached.quota_exhausted"} {
		b := newBench(t, 1, entry("gpt-6.2-sol", "high"))
		b.usage = Usage{Requests: 5, LastRequestFailed: true, LastFailure: failure}
		for range maxTries + 1 {
			b.want("the router says it is available", b.poll(), "gpt-6.2-sol")
			b.finish(OutcomeFail)
		}
		if attempt := b.service.doc.Sets[0].Attempts[0]; attempt.State != AttemptPending || !attempt.Discarded[len(attempt.Discarded)-1].Postponed {
			t.Fatalf("%s: attempt = %+v", failure, attempt)
		}
	}
}

func TestPostponedTriesDoNotCountButAreBounded(t *testing.T) {
	b := newBench(t, 1, entry("gpt-6.2-sol", "high"))
	b.usage = Usage{Requests: 5, LastRequestFailed: true}
	try := func() {
		b.quota["gpt-6.2-sol"] = AvailabilityInfo{}
		b.want("try", b.poll(), "gpt-6.2-sol")
		b.quota["gpt-6.2-sol"] = AvailabilityInfo{State: Unavailable, RetryAt: b.clock.now.Add(time.Hour)}
		b.finish(OutcomeFail)
	}
	for range maxPostponed {
		try()
	}
	attempt := &b.service.doc.Sets[0].Attempts[0]
	if attempt.State != AttemptPending || attempt.Tries != maxPostponed {
		t.Fatalf("attempt = %+v", attempt)
	}
	for range maxTries {
		try()
	}
	if attempt.State != AttemptDone || attempt.Outcome != OutcomeInvalid || attempt.Tries != maxPostponed+maxTries {
		t.Fatalf("attempt = %+v", attempt)
	}
}

func TestOverloadedTaskIsRepeatedAtOnceForHours(t *testing.T) {
	b := newBench(t, 1, entry("gpt-6.2-sol", "high"))
	attempt := &b.service.doc.Sets[0].Attempts[0]
	overloaded := func() {
		b.want("try", b.poll(), "gpt-6.2-sol")
		b.usage = Usage{Requests: 5, LastRequestFailed: true, LastFailure: "provider.overloaded"}
		b.finish(OutcomeFail)
	}
	// The model's two tasks take turns.
	for range 2 * (maxPostponed + maxTries) {
		overloaded()
	}
	if attempt.State != AttemptPending || !attempt.Discarded[0].Postponed {
		t.Fatalf("attempt = %+v", attempt)
	}
	b.clock.advance(troubleLimit)
	for range maxTries {
		if attempt.State != AttemptPending {
			t.Fatalf("the normal tries are left: %+v", attempt)
		}
		overloaded()
		overloaded()
	}
	if attempt.State != AttemptDone || attempt.Outcome != OutcomeInvalid {
		t.Fatalf("attempt = %+v", attempt)
	}
}

func TestOverloadedModelDoesNotStarveTheOthers(t *testing.T) {
	b := newBench(t, 1, entry("gpt-6.2-sol", "high"), entry("claude-opus-5-6", "high"))
	for range 2 {
		b.want("untried tasks first", b.poll(), "gpt-6.2-sol")
		b.usage = Usage{Requests: 5, LastRequestFailed: true, LastFailure: "provider.overloaded"}
		b.finish(OutcomeFail)
	}
	b.usage = Usage{Requests: 1}
	for range 2 {
		b.want("the healthy model", b.poll(), "claude-opus-5-6")
		b.finish(OutcomePass)
	}
	b.want("the overloaded task again", b.poll(), "gpt-6.2-sol")
}

func TestLastingErrorsAreNotRepeatedForHours(t *testing.T) {
	b := newBench(t, 1, entry("gpt-6.2-sol", "high"))
	b.usage = Usage{Requests: 5, LastRequestFailed: true, LastFailure: "client.unsupported_parameter"}
	for range maxTries {
		b.want("try", b.poll(), "gpt-6.2-sol")
		b.finish(OutcomeFail)
	}
	if attempt := b.service.doc.Sets[0].Attempts[0]; attempt.State != AttemptDone || attempt.Outcome != OutcomeInvalid {
		t.Fatalf("attempt = %+v", attempt)
	}
}

func TestFullLoadLimitPostpones(t *testing.T) {
	b := newBench(t, 1, entry("gpt-6.2-sol", "high"))
	b.usage = Usage{Requests: 5, LastRequestFailed: true}
	b.want("try", b.poll(), "gpt-6.2-sol")
	b.quota["gpt-6.2-sol"] = AvailabilityInfo{State: AvailableSoon}
	b.finish(OutcomeFail)
	if attempt := b.service.doc.Sets[0].Attempts[0]; attempt.State != AttemptPending || !attempt.Discarded[0].Postponed {
		t.Fatalf("attempt = %+v", attempt)
	}
}

func TestRepeatedTaskKeepsItsMeasuredMemory(t *testing.T) {
	b := newBench(t, 1, entry("gpt-6.2-sol", "high"))
	attempt := &b.service.doc.Sets[0].Attempts[0]
	attempt.Discarded = []Attempt{{Case: attempt.Case, Resources: &TaskResources{PeakMemoryMB: 5000}}}
	if peak, known := b.service.peakLocked(attempt.Case); !known || peak != 5000 {
		t.Fatalf("peak = %d, %v", peak, known)
	}
}

func TestTelemetryLeavesOutLaterRunEvents(t *testing.T) {
	b := newBench(t, 1, entry("gpt-6.2-sol", "high"))
	b.poll()
	b.clock.advance(time.Minute)
	lease := b.running[0]
	if err := b.service.Report(Report{Lease: lease, Outcome: OutcomeFail, SessionID: "codex:1"}); err != nil {
		t.Fatal(err)
	}
	b.clock.advance(settleDelay)
	b.service.eventLocked(Event{Kind: EventWaitingHost})
	b.service.settle(context.Background())
	record, ok := b.service.Telemetry(lease)
	if !ok || !slices.ContainsFunc(record.Events, func(event Event) bool { return event.Kind == EventTaskFinished }) ||
		slices.ContainsFunc(record.Events, func(event Event) bool { return event.Kind == EventWaitingHost }) {
		t.Fatalf("record = %+v, %v", record, ok)
	}
}

func TestRunWaitsForQuotaOnlyWhenNothingElseIsLeft(t *testing.T) {
	b := newBench(t, 1, entry("gpt-6.2-sol", "high"), entry("claude-opus-5-6", "high"))
	b.quota["gpt-6.2-sol"] = AvailabilityInfo{State: Unavailable, RetryAt: b.clock.now.Add(20 * time.Hour)}
	b.quota["claude-opus-5-6"] = AvailabilityInfo{State: Unavailable, RetryAt: b.clock.now.Add(2 * time.Hour)}
	b.want("nothing usable", b.pollFor(110*time.Minute))
	active := b.active()
	if active.Wait == nil || active.Wait.Reason != "quota" || !active.Wait.RetryAt.Equal(b.quota["claude-opus-5-6"].RetryAt) || active.Targets[0].Skipped != 0 {
		t.Fatalf("a model with a late reset must stay while another returns soon: %+v", active)
	}
	// A restart must not restart the three hours.
	restarted, err := New(Options{Path: b.path, Now: b.service.options.Now})
	if err != nil || restarted.doc.Sets[0].Wait == nil || !restarted.doc.Sets[0].Wait.Since.Equal(active.Wait.Since) {
		t.Fatalf("wait lost on restart: %v", err)
	}
	b.quota["claude-opus-5-6"] = AvailabilityInfo{}
	b.want("quota is back", b.poll(), "claude-opus-5-6")
	if b.active().Wait != nil {
		t.Fatal("the wait must end when a task starts")
	}
	b.finish(OutcomePass)
	b.poll()
	b.finish(OutcomePass)
	// Only the model whose reset is too far away is left.
	b.poll()
	b.service.advance()
	set := b.service.Results().Sets[0]
	if set.State != SetCompleted || set.Targets[0].InvalidReasons[ReasonQuotaExhausted] != 2 || set.Targets[1].Passed != 2 {
		t.Fatalf("set = %+v", set)
	}
}

func TestQuotaWaitEndsAfterThreeHours(t *testing.T) {
	b := newBench(t, 1, entry("gpt-6.2-sol", "high"))
	// The reset keeps moving, as rolling limits do.
	b.quota["gpt-6.2-sol"] = AvailabilityInfo{State: AvailableSoon}
	b.want("waiting", b.pollFor(waitLimit-time.Minute))
	if b.active().Targets[0].Skipped != 0 {
		t.Fatal("skipped too early")
	}
	b.pollFor(2 * time.Minute)
	if reasons := b.service.Results().Sets[0].Targets[0].InvalidReasons; reasons[ReasonQuotaExhausted] != 2 {
		t.Fatalf("reasons = %v", reasons)
	}
}

func TestModelWithoutKnownResetIsSkippedAfterGrace(t *testing.T) {
	b := newBench(t, 1, entry("gpt-6.3-astra", "medium", "high"), entry("claude-opus-5-6", "high"))
	b.quota["gpt-6.3-astra"] = AvailabilityInfo{State: Unavailable}
	b.want("the other model runs first", b.poll(), "claude-opus-5-6")
	b.pollFor(10 * time.Minute)
	b.finish(OutcomePass)
	b.poll()
	if b.active().Targets[0].Skipped != 0 {
		t.Fatal("skipped while another model had work")
	}
	b.finish(OutcomePass)
	b.want("grace", b.pollFor(skipAfter-20*time.Second))
	if b.active().Targets[0].Skipped != 0 {
		t.Fatal("skipped inside the grace period")
	}
	if b.service.doc.KeyHash != "" {
		t.Fatal("no key may work while nothing runs")
	}
	b.pollFor(time.Minute)
	logs := b.service.Logs(LogQuery{Result: "skipped", Page: 1, PageSize: 10})
	if logs.Total != 2 || logs.Entries[0].Reason != ReasonNoCredential || logs.Entries[0].ID == logs.Entries[1].ID || !logs.Entries[0].HasTelemetry {
		t.Fatalf("logs = %+v", logs)
	}
}

func TestResourcesStartOneTaskAtATime(t *testing.T) {
	b := newBench(t, 4, entry("gpt-6.2-sol", "high"), entry("claude-opus-5-6", "high"))
	b.measure = true
	b.want("nothing before a minute is measured", b.pollFor(time.Minute))
	b.want("first task", b.pollFor(10*time.Second), "gpt-6.2-sol")
	b.phase = PhaseStarting
	b.want("while it starts", b.pollFor(5*time.Minute))
	if hold := b.active().Parallel.Hold; hold != HoldMeasuring {
		t.Fatalf("hold = %q", hold)
	}
	b.phase = PhaseWorking
	b.want("until it was measured for a minute", b.pollFor(time.Minute))
	b.want("then one more", b.pollFor(10*time.Second), "claude-opus-5-6")
	parallel := b.service.parallel
	b.finish(OutcomePass)
	resources := b.service.doc.Sets[0].Attempts[0].Resources
	if resources == nil || resources.PeakMemoryMB != 300 || resources.AvgCPUPercent != 50 || resources.Samples < 30 {
		t.Fatalf("resources = %+v, parallel = %+v", resources, parallel)
	}
}

func TestMemoryDecidesAboutTasks(t *testing.T) {
	b := newBench(t, 4, entry("gpt-6.2-sol", "high"), entry("claude-opus-5-6", "high"))
	b.measure = true
	b.docker = &ResourcePool{CPUPercent: 20, CPUs: 8, MemoryTotalMB: 20000, MemoryAvailableMB: 4000}
	b.want("the first unknown task needs 4 GB in the container machine too", b.pollFor(2*time.Minute))
	active := b.active()
	if active.Wait == nil || active.Wait.Reason != "host" || active.Parallel.Hold != HoldMemory || active.Parallel.NeededMB != 4096 || active.Parallel.AvailableMB != 4000 {
		t.Fatalf("active = %+v %+v", active.Wait, active.Parallel)
	}
	b.docker.MemoryAvailableMB = 4096
	b.want("enough", b.poll(), "gpt-6.2-sol")
	// The task peaked at 1000 MB and dropped to 200, so it may grow by 800 again.
	b.taskMB = 1000
	b.pollFor(30 * time.Second)
	b.taskMB = 200
	b.docker.MemoryAvailableMB = 1000 + 2048 + 800 - 1
	b.want("1 MB short", b.pollFor(3*time.Minute))
	if parallel := b.active().Parallel; parallel.Hold != HoldMemory || parallel.NeededMB != 3048 || parallel.AvailableMB != 3047 || parallel.ReservedMB != 800 || b.active().Wait != nil {
		t.Fatalf("parallel = %+v", parallel)
	}
	settings := b.service.Status().Settings
	settings.TaskHeadroomMB = 2047
	if err := b.service.UpdateSettings(settings); err != nil {
		t.Fatal(err)
	}
	b.want("a smaller headroom applies at once", b.poll(), "claude-opus-5-6")
}

func TestEndedTaskReservesNothing(t *testing.T) {
	b := newBench(t, 4, entry("gpt-6.2-sol", "high"), entry("claude-opus-5-6", "high"))
	b.measure = true
	b.docker = &ResourcePool{CPUPercent: 20, CPUs: 8, MemoryTotalMB: 20000, MemoryAvailableMB: 4000}
	b.want("no room for the first task", b.pollFor(2*time.Minute))
	b.docker.MemoryAvailableMB = 4096
	b.want("enough", b.poll(), "gpt-6.2-sol")
	b.docker.MemoryAvailableMB = 3000
	b.taskMB = 1000
	b.pollFor(30 * time.Second)
	b.taskMB = 200
	b.want("no room for the second", b.pollFor(3*time.Minute))
	if parallel := b.active().Parallel; parallel.Running != 1 || parallel.ReservedMB != 800 || parallel.CPUSince == nil {
		t.Fatalf("parallel = %+v", parallel)
	}
	b.finish(OutcomePass)
	if parallel := b.active().Parallel; parallel.Running != 0 || parallel.ReservedMB != 0 || parallel.CPUSince != nil {
		t.Fatalf("after the task ended: parallel = %+v", parallel)
	}
}

func TestBusyProcessorHoldsTasks(t *testing.T) {
	b := newBench(t, 4, entry("gpt-6.2-sol", "high"), entry("claude-opus-5-6", "high"))
	b.measure = true
	b.host.CPUPercent = 95
	b.want("busy", b.pollFor(8*time.Minute))
	b.host.CPUPercent = 10
	b.want("the average is still too high", b.pollFor(2*time.Minute))
	if active := b.active(); active.Parallel.Hold != HoldCPU || active.Wait == nil || active.Wait.Reason != "host" {
		t.Fatalf("active = %+v", active.Parallel)
	}
	started := []string{}
	for limit := 0; len(started) == 0 && limit < 30; limit++ {
		started = b.pollFor(10 * time.Second)
	}
	b.want("the window moved on", started, "gpt-6.2-sol")
	// The new task alone keeps the machine busy, although ten minutes average below the limit.
	b.host.CPUPercent = 70
	b.want("busy since the newest task", b.pollFor(2*time.Minute))
	if parallel := b.active().Parallel; parallel.Hold != HoldCPU || parallel.CPUPercent != 70 || parallel.CPUSince == nil || !parallel.CPUSince.Equal(b.service.doc.Runner.LastSeenAt.Add(-cpuWindow)) {
		t.Fatalf("parallel = %+v", parallel)
	}
}

func TestBusyHostSkipsAfterThreeHours(t *testing.T) {
	b := newBench(t, 4, entry("gpt-6.2-sol", "high"))
	b.measure = true
	b.host.CPUPercent = 99
	b.want("busy", b.pollFor(waitLimit+3*time.Minute))
	target := b.service.Results().Sets[0].Targets[0]
	if target.InvalidReasons[ReasonHostBusy] != 2 {
		t.Fatalf("target = %+v", target)
	}
	logs := b.service.Logs(LogQuery{Result: "skipped", Page: 1, PageSize: 10})
	record, ok := b.service.Telemetry(logs.Entries[0].ID)
	if !ok || len(record.Samples) < 300 || record.Samples[0].Host.CPUPercent != 99 || !strings.Contains(b.kinds(), EventWaitingHost) {
		t.Fatalf("record = %d samples, %v", len(record.Samples), ok)
	}
}

func TestFailedMeasurementAllowsOneTask(t *testing.T) {
	b := newBench(t, 4, entry("gpt-6.2-sol", "high"), entry("claude-opus-5-6", "high"))
	b.measure, b.failing = true, "top failed"
	b.want("one", b.poll(), "gpt-6.2-sol")
	b.want("only one", b.pollFor(5*time.Minute))
	b.finish(OutcomePass)
	if started := b.poll(); len(started) != 1 {
		t.Fatalf("started = %v", started)
	}
}

func TestTelemetryIsKeptForTasksThatDidNotPass(t *testing.T) {
	b := newBench(t, 2, entry("gpt-6.2-sol", "high"), entry("claude-opus-5-6", "high"))
	b.measure = true
	b.pollFor(70 * time.Second)
	b.pollFor(2 * time.Minute)
	if shown := b.active().Parallel.Running; len(b.running) != 2 || shown != 2 {
		t.Fatalf("running = %v, shown %d", b.running, shown)
	}
	failed := b.finish(OutcomeFail)
	passed := b.finish(OutcomePass)
	check := func(when string, service *Service) {
		t.Helper()
		record, ok := service.Telemetry(failed)
		if !ok || len(record.Samples) < 10 || len(record.Events) == 0 {
			t.Fatalf("%s: record = %+v, %v", when, record, ok)
		}
		for _, sample := range record.Samples {
			for _, task := range sample.Tasks {
				if task.TargetID == "" || task.Case == "" {
					t.Fatalf("%s: the task has no name: %+v", when, task)
				}
				if task.Lease != failed {
					t.Fatalf("%s: another task's sample was kept: %s", when, task.Lease)
				}
			}
		}
		if _, ok = service.Telemetry(passed); ok {
			t.Fatalf("%s: a passed task needs no record", when)
		}
	}
	check("before writing", b.service)
	b.service.flushTelemetry()
	if len(b.service.live.records) != 0 {
		t.Fatal("written records must leave memory")
	}
	restarted, err := New(Options{Path: b.path, Now: b.service.options.Now})
	if err != nil {
		t.Fatal(err)
	}
	check("after a restart", restarted)
	info, err := os.Stat(b.service.telemetryPath(failed))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("file = %v, %v", info, err)
	}
	if _, ok := b.service.Telemetry("../../etc/passwd:1:1"); ok {
		t.Fatal("an unknown run was read")
	}
	for _, entry := range b.service.Logs(LogQuery{Page: 1, PageSize: 10}).Entries {
		if entry.HasTelemetry != (entry.ID == failed) {
			t.Fatalf("entry = %+v", entry)
		}
	}
}

func TestOldTelemetryIsRemoved(t *testing.T) {
	b := newBench(t, 1, entry("gpt-6.2-sol", "high"))
	directory := b.service.telemetryDir()
	for _, name := range []string{"20200101T000000Z", "notes", b.service.doc.Sets[0].ID} {
		if err := os.MkdirAll(filepath.Join(directory, name), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	b.service.flushTelemetry()
	entries, _ := os.ReadDir(directory)
	if len(entries) != 2 || entries[1].Name() != "notes" {
		t.Fatalf("entries = %v", entries)
	}
}

func TestEstimates(t *testing.T) {
	b := newBench(t, 1, entry("gpt-6.2-sol", "medium", "high"), entry("gemini-4-neon", "high"))
	if b.active().Estimate != nil {
		t.Fatal("nothing was measured, so nothing can be predicted")
	}
	b.poll()
	b.clock.advance(10*time.Minute - settleDelay)
	b.finish(OutcomePass)
	active := b.active()
	// Three open Sol tasks and two Neon tasks of about ten minutes, one at a time.
	if active.Estimate == nil || active.Estimate.Basis != BasisMixed || active.Targets[0].Estimate.Basis != BasisCurrent || active.Targets[2].Estimate.Basis != BasisOthers {
		t.Fatalf("estimate = %+v, %+v", active.Estimate, active.Targets)
	}
	task := 10*time.Minute - settleDelay
	if got := time.Duration(active.Estimate.RemainingSeconds) * time.Second; got != 5*task {
		t.Fatalf("remaining = %s, want %s", got, 5*task)
	}
	if active.Targets[1].Estimate.RemainingSeconds <= active.Targets[0].Estimate.RemainingSeconds {
		t.Fatal("a later effort cannot finish before an earlier one")
	}
	// A run that waits for quota finishes after the reset.
	for _, model := range []string{"gpt-6.2-sol", "gemini-4-neon-high"} {
		b.quota[model] = AvailabilityInfo{State: Unavailable, RetryAt: b.clock.now.Add(time.Hour)}
	}
	b.poll()
	if got := time.Duration(b.active().Estimate.RemainingSeconds) * time.Second; got != time.Hour+5*task {
		t.Fatalf("remaining = %s", got)
	}
	// A model without a known reset will be skipped, and so will one that returns too late.
	for _, retryAt := range []time.Time{{}, b.clock.now.Add(waitLimit + time.Hour)} {
		b.quota["gemini-4-neon-high"] = AvailabilityInfo{State: Unavailable, RetryAt: retryAt}
		b.quota["gpt-6.2-sol"] = AvailabilityInfo{}
		b.service.checkModelsLocked(context.Background(), b.service.doc.Sets[0], b.clock.now)
		active = b.active()
		if got := time.Duration(active.Estimate.RemainingSeconds) * time.Second; got != 3*task || active.Targets[2].Estimate != nil {
			t.Fatalf("remaining = %s, %+v", got, active.Targets[2].Estimate)
		}
	}
}

func TestEstimateUsesEarlierRuns(t *testing.T) {
	b := newBench(t, 2, entry("gpt-6.2-sol", "high"))
	set := b.service.doc.Sets[0]
	old := &Set{ID: "20260101T000000Z", State: SetCancelled, Targets: slices.Clone(set.Targets), Concurrency: 2, Attempts: []Attempt{
		{TargetID: set.Targets[0].ID, Case: "a", State: AttemptDone, Outcome: OutcomePass, StartedAt: b.clock.now, EndedAt: b.clock.now.Add(8 * time.Minute)}}}
	b.service.doc.Sets = []*Set{old, set}
	estimate := b.active().Estimate
	if estimate == nil || estimate.Basis != BasisHistory || estimate.RemainingSeconds != 8*60 {
		t.Fatalf("two tasks at once should take 8 minutes: %+v", estimate)
	}
}

func TestFinishedTargetIsAssessedBeforeTheRunEnds(t *testing.T) {
	b := newBench(t, 1, entry("gpt-6.2-sol", "high"), entry("claude-opus-5-6", "high"))
	set := b.service.doc.Sets[0]
	for range 3 {
		old := &Set{State: SetCompleted, SuiteRevision: set.SuiteRevision, TaskCount: set.TaskCount, Targets: slices.Clone(set.Targets)}
		for index := range 10 {
			old.Attempts = append(old.Attempts, Attempt{TargetID: set.Targets[0].ID, Case: "a", Repeat: index, State: AttemptDone, Outcome: OutcomePass})
		}
		b.service.doc.Sets = append([]*Set{old}, b.service.doc.Sets...)
	}
	recent := func() int { return b.service.Results().Targets[0].Assessment.Recent.Graded }
	b.poll()
	b.finish(OutcomePass)
	if got := recent(); got != 20 {
		t.Fatalf("a half finished target was assessed: %d", got)
	}
	for b.service.doc.Sets[3].Attempts[1].State != AttemptDone {
		b.poll()
		b.finish(OutcomePass)
	}
	if got := recent(); got != 12 || b.service.Results().Sets[3].State != SetRunning {
		t.Fatalf("the finished target was not assessed: %d", got)
	}
}

func TestSubscribersGetUpdatesAndSlowOnesAreDropped(t *testing.T) {
	b := newBench(t, 1, entry("gpt-6.2-sol", "high"))
	b.measure = true
	b.poll()
	past, updates, cancel := b.service.Subscribe()
	defer cancel()
	if len(past.Samples) != 1 || len(past.Events) == 0 {
		t.Fatalf("past = %+v", past)
	}
	b.poll()
	samples := 0
	for len(updates) > 0 {
		samples += len((<-updates).Samples)
	}
	if samples != 1 {
		t.Fatalf("samples = %d", samples)
	}
	for range subscriberBuffer + 1 {
		b.poll()
	}
	for range updates {
	}
	if len(b.service.live.subscribers) != 0 {
		t.Fatal("a slow viewer must be dropped")
	}
}

func TestRunnerSilenceBecomesAnEvent(t *testing.T) {
	b := newBench(t, 1, entry("gpt-6.2-sol", "high"))
	b.clock.advance(runnerOnlineWindow + time.Second)
	b.service.advance()
	b.poll()
	if kinds := b.kinds(); !strings.HasPrefix(kinds, "runner_online run_started runner_offline runner_online") {
		t.Fatalf("events = %s", kinds)
	}
}
