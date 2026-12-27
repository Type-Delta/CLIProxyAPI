package benchmark

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MoeForge/moego/json"
	log "github.com/sirupsen/logrus"
)

const (
	setIDLayout  = "20060102T150405Z"
	tickInterval = 10 * time.Second
	// settleDelay gives CPA's asynchronous usage records time to arrive.
	settleDelay = 20 * time.Second
	// settleTimeout scores an attempt without usage when analytics stays down.
	settleTimeout = 10 * time.Minute
	// runnerOnlineWindow is how recently the runner must have polled to count as online.
	runnerOnlineWindow = time.Minute
	// runnerLostAfter disables the key when the runner goes silent during a set.
	runnerLostAfter = 15 * time.Minute
	setTimeout      = 72 * time.Hour
	maxTries        = 3
	// maxPostponed bounds how often one task is repeated because quota ran out, and is
	// the least number of free repeats after an overload.
	maxPostponed = 30
	// troubleLimit is how long one task is repeated for free while its provider is
	// overloaded. There is no pause between tries, because an overloaded provider still
	// answers some requests and only asking again finds out which.
	troubleLimit = 6 * time.Hour
	// attemptTimeout only ends tasks that are stuck. The CLIs and CPA retry overloaded
	// requests inside a task, which can make it take several times as long.
	attemptTimeout = 4 * time.Hour
	maxStoreBytes  = 256 << 20
	// keptSets bounds the history, over a year and a half of runs every three days.
	keptSets = 200
)

var (
	ErrInvalid       = errors.New("invalid benchmark request")
	ErrConflict      = errors.New("benchmark state conflict")
	ErrRunnerUnknown = errors.New("benchmark runner token is invalid")
)

// UsageQuery selects one task's requests among everything the benchmark key sent.
type UsageQuery struct {
	// SessionID is empty for a CLI that names no session. Its requests are those of
	// Model in the period, and those without any session.
	SessionID  string
	Model      string
	Start, End time.Time
}

// UsageReader sums CPA's own records for one task.
type UsageReader func(ctx context.Context, query UsageQuery) (Usage, error)

// Options connects the service to the rest of CPA.
type Options struct {
	// Path is the JSON state file. Empty keeps state in memory.
	Path  string
	Usage UsageReader
	// EnsureKey creates the managed client key entry when it is missing.
	EnsureKey func() error
	// Availability reports whether a credential within policy can serve the model.
	// It runs with the service locked. Nil means every model is available.
	Availability func(ctx context.Context, model string, policy *Policy) AvailabilityInfo
	// HTTPClient fetches the public feed. Nil disables fetching.
	HTTPClient *http.Client
	Now        func() time.Time
	// RunnerRelease overrides the build's RunnerRelease in tests.
	RunnerRelease string
}

type document struct {
	SchemaVersion int           `json:"schema_version"`
	Settings      Settings      `json:"settings"`
	Paused        bool          `json:"paused"`
	NextRunAt     time.Time     `json:"next_run_at,omitzero"`
	LastScheduled time.Time     `json:"last_scheduled_at,omitzero"`
	Runner        Runner        `json:"runner"`
	KeyHash       string        `json:"key_hash,omitempty"`
	Sets          []*Set        `json:"sets"`
	Public        []PublicScore `json:"public_scores"`
	PublicAt      time.Time     `json:"public_fetched_at,omitzero"`
}

// Availability is whether CPA can serve a model for the benchmark now.
type Availability int

const (
	Available Availability = iota
	// AvailableSoon means a full load limit is in the way.
	AvailableSoon
	Unavailable
)

type AvailabilityInfo struct {
	State Availability
	// RetryAt is the earliest known time a cooling credential is usable again.
	RetryAt time.Time
	// Providers could serve the model, whether or not they are usable now.
	Providers []string
}

// Policy limits which credentials the live benchmark key may use for one model.
type Policy struct {
	Providers []string
	Excluded  []string
}

// keyPolicies is the lock-free view of every model's policy in the active set.
type keyPolicies struct {
	models map[string]*Policy
	// other covers models no target names, such as a CLI's helper model.
	other *Policy
}

// Service owns benchmark settings, the active set and its history.
type Service struct {
	// startedAt gives the runner time to return, because its last poll is rarely saved.
	startedAt time.Time
	mu        sync.Mutex
	options   Options
	doc       document
	keyHash   atomic.Pointer[string]
	policies  atomic.Pointer[keyPolicies]
	nextFetch time.Time
	fetchErr  string
	wake      chan struct{}
	// models is the last availability check of each model in the active set.
	models map[string]*modelState
	// parallel is the last decision about starting another task.
	parallel Parallel
	live     liveState
	// release is the runner build this CPA wants.
	release release
}

func New(options Options) (*Service, error) {
	if options.Now == nil {
		options.Now = time.Now
	}
	if options.RunnerRelease == "" {
		options.RunnerRelease = RunnerRelease
	}
	service := &Service{release: parseRelease(options.RunnerRelease), startedAt: options.Now(), options: options, doc: document{SchemaVersion: 1, Settings: defaultSettings()}, wake: make(chan struct{}, 1)}
	if options.Path != "" {
		if err := service.load(); err != nil {
			return nil, err
		}
	}
	service.publishLocked()
	return service, nil
}

func (s *Service) load() error {
	info, err := os.Stat(s.options.Path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect benchmark state: %w", err)
	}
	if info.Size() > maxStoreBytes {
		return fmt.Errorf("benchmark state file is too large")
	}
	data, err := os.ReadFile(s.options.Path)
	if err != nil {
		return fmt.Errorf("read benchmark state: %w", err)
	}
	doc := document{Settings: defaultSettings()}
	if err = json.Unmarshal(data, &doc); err != nil {
		return fmt.Errorf("decode benchmark state: %w", err)
	}
	if doc.SchemaVersion != 1 {
		return fmt.Errorf("unsupported benchmark state version %d", doc.SchemaVersion)
	}
	if err = doc.Settings.normalize(); err != nil {
		return fmt.Errorf("benchmark settings: %w", err)
	}
	s.doc = doc
	if set := s.activeLocked(); set != nil {
		for index := range set.Attempts {
			if attempt := &set.Attempts[index]; attempt.State == AttemptRunning {
				attempt.Interrupted = true
			}
		}
	}
	return nil
}

func (s *Service) persistLocked() error {
	s.publishLocked()
	if s.options.Path == "" {
		return nil
	}
	data, err := json.Marshal(s.doc)
	if err != nil {
		return fmt.Errorf("encode benchmark state: %w", err)
	}
	if err = writeFileAtomic(s.options.Path, data); err != nil {
		return fmt.Errorf("write benchmark state: %w", err)
	}
	return nil
}

// writeFileAtomic replaces a private file, so a crash never leaves half of one.
func writeFileAtomic(path string, data []byte) error {
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return fmt.Errorf("create directory: %w", err)
	}
	temporary, err := os.CreateTemp(directory, ".benchmarks-*")
	if err != nil {
		return fmt.Errorf("create temporary file: %w", err)
	}
	name := temporary.Name()
	_, err = temporary.Write(data)
	if err == nil {
		err = temporary.Sync()
	}
	if errClose := temporary.Close(); err == nil {
		err = errClose
	}
	if err == nil && runtime.GOOS != "windows" {
		err = os.Chmod(name, 0o600)
	}
	if err == nil {
		err = os.Rename(name, path)
	}
	if err != nil {
		_ = os.Remove(name)
	}
	return err
}

// saveLocked persists background progress, where there is no caller to tell.
func (s *Service) saveLocked() {
	if err := s.persistLocked(); err != nil {
		log.WithError(err).Error("failed to save benchmark state")
	}
}

// publishLocked refreshes the lock-free view used on the request path.
func (s *Service) publishLocked() {
	hash := s.doc.KeyHash
	s.keyHash.Store(&hash)
	s.policies.Store(s.policiesLocked())
	s.notifyLocked(StreamUpdate{})
}

// policiesLocked gives each model of the active set the providers its targets chose. A
// running target decides alone, because targets that disagree about one model never overlap.
func (s *Service) policiesLocked() *keyPolicies {
	policies := &keyPolicies{models: make(map[string]*Policy), other: &Policy{}}
	set := s.activeLocked()
	if set == nil {
		return policies
	}
	running := make(map[string]struct{})
	for index := range set.Attempts {
		if attempt := &set.Attempts[index]; attempt.State == AttemptRunning {
			running[attempt.TargetID] = struct{}{}
		}
	}
	merge := func(targets []Target) *Policy {
		policy := &Policy{Excluded: set.Excluded}
		for _, target := range targets {
			if len(target.Providers) == 0 {
				policy.Providers = nil
				break
			}
			policy.Providers = append(policy.Providers, target.Providers...)
		}
		slices.Sort(policy.Providers)
		policy.Providers = slices.Compact(policy.Providers)
		return policy
	}
	var active []Target
	byModel := make(map[string][]Target)
	for _, target := range set.Targets {
		name := strings.ToLower(target.Model)
		byModel[name] = append(byModel[name], target)
		if _, busy := running[target.ID]; busy {
			active = append(active, target)
		}
	}
	for name, targets := range byModel {
		var busy []Target
		for _, target := range active {
			if strings.EqualFold(target.Model, name) {
				busy = append(busy, target)
			}
		}
		if len(busy) > 0 {
			targets = busy
		}
		policies.models[name] = merge(targets)
	}
	policies.other = merge(active)
	return policies
}

// KeyValid reports whether token is the current benchmark key.
func (s *Service) KeyValid(token string) bool {
	if s == nil || token == "" {
		return false
	}
	hash := s.keyHash.Load()
	return hash != nil && *hash != "" && hashMatches(*hash, token)
}

// Policy returns the credential limits for one requested model. A thinking suffix, or an
// effort in the name as Antigravity sends it, does not change the model.
func (s *Service) Policy(model string) *Policy {
	policies := s.policies.Load()
	name, _, _ := strings.Cut(strings.ToLower(strings.TrimSpace(model)), "(")
	if policy := policies.models[name]; policy != nil {
		return policy
	}
	if cut := strings.LastIndexByte(name, '-'); cut > 0 && slices.Contains(Efforts, name[cut+1:]) {
		if policy := policies.models[name[:cut]]; policy != nil {
			return policy
		}
	}
	return policies.other
}

// Restricts reports whether any credential could be off limits.
func (p *Policy) Restricts() bool {
	return p != nil && len(p.Providers)+len(p.Excluded) > 0
}

// Label names the allowed providers for routing traces; empty when any may be used.
func (p *Policy) Label() string {
	if len(p.Providers) == 0 {
		return ""
	}
	return strings.Join(p.Providers, ", ") + " only"
}

// Allows reports whether the benchmark key may use a credential.
func (p *Policy) Allows(provider, credentialID string) bool {
	if p == nil {
		return true
	}
	if len(p.Providers) > 0 && !slices.Contains(p.Providers, strings.ToLower(strings.TrimSpace(provider))) {
		return false
	}
	return !slices.Contains(p.Excluded, credentialID)
}

func hashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func hashMatches(hash, token string) bool {
	return hash != "" && subtle.ConstantTimeCompare([]byte(hash), []byte(hashToken(token))) == 1
}

func newToken(prefix string) (string, error) {
	random := make([]byte, 32)
	if _, err := rand.Read(random); err != nil {
		return "", fmt.Errorf("generate token: %w", err)
	}
	return prefix + hex.EncodeToString(random), nil
}

func (s *Service) activeLocked() *Set {
	if count := len(s.doc.Sets); count > 0 && s.doc.Sets[count-1].State == SetRunning {
		return s.doc.Sets[count-1]
	}
	return nil
}

// Run drives the schedule and finishes attempts until ctx ends.
func (s *Service) Run(ctx context.Context) {
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	for {
		s.tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-s.wake:
		}
	}
}

func (s *Service) tick(ctx context.Context) {
	s.settle(ctx)
	s.advance()
	s.flushTelemetry()
	s.refreshPublic(ctx)
}

// settle joins reported attempts with CPA's usage records.
func (s *Service) settle(ctx context.Context) {
	type job struct {
		setID, session string
		model          string
		id, tries      int
		start, end     time.Time
		byTime         bool
	}
	now := s.options.Now()
	s.mu.Lock()
	var jobs []job
	if set := s.activeLocked(); set != nil {
		for index := range set.Attempts {
			attempt := &set.Attempts[index]
			if attempt.State == AttemptSettling && now.Sub(attempt.EndedAt) >= settleDelay {
				target := set.target(attempt.TargetID)
				jobs = append(jobs, job{set.ID, attempt.SessionID, target.Model, attempt.ID, attempt.Tries, attempt.StartedAt, attempt.EndedAt,
					!target.Harness.sendsSessionID()})
			}
		}
	}
	s.mu.Unlock()
	for _, item := range jobs {
		var usage *Usage
		if s.options.Usage != nil && (item.session != "" || item.byTime) {
			query := UsageQuery{SessionID: item.session, Model: item.model, Start: item.start.Add(-time.Minute), End: item.end.Add(time.Minute)}
			if item.byTime {
				query.SessionID, query.Start, query.End = "", item.start, item.end
			}
			readCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			read, err := s.options.Usage(readCtx, query)
			cancel()
			if err != nil {
				if now.Sub(item.end) < settleTimeout {
					continue
				}
				log.WithError(err).Warn("benchmark attempt scored without usage records")
			} else if read.Requests == 0 && now.Sub(item.end) < settleTimeout/5 {
				continue
			} else {
				usage = &read
			}
		}
		s.mu.Lock()
		set := s.activeLocked()
		if set != nil && set.ID == item.setID {
			attempt := &set.Attempts[item.id]
			if attempt.State == AttemptSettling && attempt.Tries == item.tries {
				s.finishLocked(ctx, set, attempt, usage)
				s.saveLocked()
			}
		}
		s.mu.Unlock()
	}
}

// finishLocked decides the final outcome. A failed answer only counts against
// the model when its last request succeeded; otherwise the provider cut it off.
// When quota or the provider's capacity ran out, the try is repeated for free.
func (s *Service) finishLocked(ctx context.Context, set *Set, attempt *Attempt, usage *Usage) {
	attempt.Usage = usage
	if attempt.Outcome != OutcomePass && usage != nil {
		switch {
		case usage.Requests == 0:
			attempt.Outcome, attempt.Reason = OutcomeInvalid, ReasonNoRequests
		case usage.LastRequestFailed:
			attempt.Outcome, attempt.Reason = OutcomeInvalid, ReasonProviderError
		}
	}
	outOfQuota, troubles, troubleSince := 0, 0, time.Time{}
	for index := range attempt.Discarded {
		switch try := &attempt.Discarded[index]; {
		case !try.Postponed:
		case try.Usage.temporaryFailure():
			if troubleSince.IsZero() {
				troubleSince = try.EndedAt
			}
			troubles++
		default:
			outOfQuota++
		}
	}
	if attempt.Outcome == OutcomeInvalid && attempt.Reason == ReasonProviderError {
		if usage.temporaryFailure() {
			attempt.Postponed = troubles < maxPostponed || attempt.EndedAt.Sub(troubleSince) < troubleLimit
		} else if outOfQuota < maxPostponed {
			attempt.Postponed = s.availabilityLocked(ctx, set, set.target(attempt.TargetID)).State != Available
		}
	}
	event := Event{Kind: EventTaskFinished, TargetID: attempt.TargetID, Case: attempt.Case, Result: string(attempt.Outcome),
		Reason: attempt.Reason, Detail: attempt.Detail}
	retry := attempt.Outcome == OutcomeInvalid && (attempt.Postponed ||
		((attempt.Reason != ReasonTimeout || attempt.Interrupted) && attempt.Tries-outOfQuota-troubles < maxTries))
	if retry {
		event.Kind = EventTaskRetried
	}
	s.eventLocked(event)
	if attempt.Outcome != OutcomePass {
		s.recordTryLocked(set, attempt)
	}
	attempt.State = AttemptDone
	if retry {
		discarded := *attempt
		discarded.Discarded = nil
		*attempt = Attempt{ID: attempt.ID, TargetID: attempt.TargetID, Case: attempt.Case, Repeat: attempt.Repeat,
			State: AttemptPending, Tries: attempt.Tries, Discarded: append(attempt.Discarded, discarded)}
	}
}

// advance ends finished sets, disables idle keys and starts due schedules.
func (s *Service) advance() {
	now := s.options.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.trackRunnerLocked(now)
	if set := s.activeLocked(); set != nil {
		running, open := 0, 0
		for index := range set.Attempts {
			switch set.Attempts[index].State {
			case AttemptRunning:
				running++
				open++
			case AttemptPending, AttemptSettling:
				open++
			}
		}
		switch {
		case open == 0:
			s.endSetLocked(set, SetCompleted, "")
			s.logAssessmentsLocked(set)
		case now.Sub(set.StartedAt) > setTimeout:
			s.endSetLocked(set, SetFailed, "time_limit")
		case set.MaxCostUSD > 0 && float64(set.costNanoUSD())/1e9 >= set.MaxCostUSD:
			s.endSetLocked(set, SetCancelled, "cost_limit")
		case s.doc.KeyHash != "" && (min(now.Sub(s.doc.Runner.LastSeenAt), now.Sub(s.startedAt)) > runnerLostAfter || (running == 0 && (s.doc.Paused || set.Wait != nil))):
			s.doc.KeyHash = ""
		default:
			return
		}
		s.saveLocked()
		return
	}
	updating, failed := s.updatingLocked(now)
	if failed {
		s.saveLocked()
	}
	if updating || s.doc.Paused || s.doc.NextRunAt.IsZero() || now.Before(s.doc.NextRunAt) || len(s.doc.Runner.Cases) == 0 {
		return
	}
	targets := s.doc.Settings.targets(true)
	if len(targets) == 0 {
		return
	}
	if err := s.startLocked("schedule", targets); err != nil {
		log.WithError(err).Error("failed to start the scheduled benchmark")
		return
	}
	s.doc.LastScheduled = now.UTC()
	s.doc.NextRunAt = s.doc.Settings.nextOccurrence(now, now, s.doc.Settings.IntervalDays)
	s.saveLocked()
}

func (s *Service) endSetLocked(set *Set, state SetState, reason string) {
	set.State, set.Reason, set.EndedAt, set.Wait = state, reason, s.options.Now().UTC(), nil
	s.doc.KeyHash = ""
	s.eventLocked(Event{Kind: EventRunEnded, Result: string(state), Reason: reason})
}

func (s *Service) logAssessmentsLocked(set *Set) {
	for _, target := range set.Targets {
		if result := s.assessLocked(target.ID); result.Status == StatusDrop {
			log.WithFields(log.Fields{"target": target.ID, "change_percent": *result.ChangePercent, "p_value": *result.PValue}).
				Warn("benchmark pass rate dropped")
		}
	}
}

func (s *Service) startLocked(trigger string, targets []Target) error {
	if s.activeLocked() != nil {
		return fmt.Errorf("%w: a benchmark is already running", ErrConflict)
	}
	if len(targets) == 0 {
		return fmt.Errorf("%w: select at least one model", ErrInvalid)
	}
	if len(s.doc.Runner.Cases) == 0 {
		return fmt.Errorf("%w: connect the runner first", ErrConflict)
	}
	if updating, _ := s.updatingLocked(s.options.Now()); updating {
		return fmt.Errorf("%w: the runner is updating, try again in a minute", ErrConflict)
	}
	if s.options.EnsureKey != nil {
		if err := s.options.EnsureKey(); err != nil {
			return err
		}
	}
	settings, now := s.doc.Settings, s.options.Now().UTC()
	// The suite's order is fixed and already mixes its repositories, so the
	// first N tasks give every set the same comparable subset.
	cases := s.doc.Runner.Cases[:min(settings.TaskCount, len(s.doc.Runner.Cases))]
	set := &Set{ID: now.Format(setIDLayout), Trigger: trigger, State: SetRunning, StartedAt: now,
		SuiteRevision: s.doc.Runner.SuiteRevision, TaskCount: len(cases), Repeats: settings.Repeats,
		Concurrency: settings.Concurrency, Excluded: slices.Clone(settings.ExcludedCredentials),
		MaxCostUSD: settings.MaxCostUSD, Targets: slices.Clone(targets)}
	for _, target := range targets {
		for repeat := range settings.Repeats {
			for _, name := range cases {
				set.Attempts = append(set.Attempts, Attempt{ID: len(set.Attempts), TargetID: target.ID,
					Case: name, Repeat: repeat + 1, State: AttemptPending})
			}
		}
	}
	s.doc.Sets = append(s.doc.Sets[max(0, len(s.doc.Sets)-keptSets+1):], set)
	s.doc.KeyHash = ""
	s.models, s.parallel = nil, Parallel{}
	s.live.prune = true
	s.eventLocked(Event{Kind: EventRunStarted, Reason: trigger})
	return nil
}

func (s *Service) wakeUp() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// UpdateSettings replaces the settings and moves the next scheduled run.
func (s *Service) UpdateSettings(settings Settings) error {
	if err := settings.normalize(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(settings.Models) > 0 && s.options.EnsureKey != nil {
		if err := s.options.EnsureKey(); err != nil {
			return err
		}
	}
	previous := s.doc
	s.doc.Settings = settings
	s.rescheduleLocked()
	if err := s.persistLocked(); err != nil {
		s.doc = previous
		s.publishLocked()
		return err
	}
	s.wakeUp()
	return nil
}

func (s *Service) rescheduleLocked() {
	settings, now := s.doc.Settings, s.options.Now()
	switch {
	case len(settings.targets(true)) == 0:
		s.doc.NextRunAt = time.Time{}
	case s.doc.LastScheduled.IsZero():
		s.doc.NextRunAt = settings.nextOccurrence(now, now, 0)
	default:
		s.doc.NextRunAt = settings.nextOccurrence(now, s.doc.LastScheduled, settings.IntervalDays)
	}
}

// Start begins a manual set. No target IDs means every configured target.
func (s *Service) Start(ids []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	targets := []Target{}
	for _, target := range s.doc.Settings.targets(false) {
		if len(ids) == 0 || slices.Contains(ids, target.ID) {
			targets = append(targets, target)
		}
	}
	for _, id := range ids {
		if !slices.ContainsFunc(targets, func(target Target) bool { return target.ID == id }) {
			return fmt.Errorf("%w: unknown model %q", ErrInvalid, id)
		}
	}
	if s.doc.Paused {
		return fmt.Errorf("%w: benchmarks are paused", ErrConflict)
	}
	if err := s.startLocked("manual", targets); err != nil {
		return err
	}
	return s.persistLocked()
}

// SetPaused stops or resumes both new tasks and the schedule. Running tasks finish.
func (s *Service) SetPaused(paused bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.doc.Paused = paused
	if !paused && !s.doc.NextRunAt.IsZero() && !s.doc.NextRunAt.After(s.options.Now()) {
		// A run missed while paused waits for the next regular slot.
		s.rescheduleLocked()
	}
	s.wakeUp()
	return s.persistLocked()
}

// Cancel ends the active set and disables its key at once. A set ID must match it.
func (s *Service) Cancel(setID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	set := s.activeLocked()
	if set == nil {
		return fmt.Errorf("%w: no benchmark is running", ErrConflict)
	}
	if setID != "" && set.ID != setID {
		return fmt.Errorf("%w: another benchmark is running now", ErrConflict)
	}
	s.endSetLocked(set, SetCancelled, "operator")
	return s.persistLocked()
}

// CreateRunnerToken replaces the runner token and returns the new one once.
func (s *Service) CreateRunnerToken() (string, error) {
	token, err := newToken("cpa-runner-")
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.options.EnsureKey != nil {
		if err = s.options.EnsureKey(); err != nil {
			return "", err
		}
	}
	s.doc.Runner.TokenHash = hashToken(token)
	s.doc.Runner.CreatedAt = s.options.Now().UTC()
	s.doc.Runner.LastSeenAt = time.Time{}
	// The old runner may still hold the benchmark key.
	s.doc.KeyHash = ""
	return token, s.persistLocked()
}

// PollRequest is the runner's heartbeat and request for work.
type PollRequest struct {
	Host          string   `json:"host"`
	Version       string   `json:"version"`
	SuiteRevision string   `json:"suite_revision"`
	Cases         []string `json:"cases"`
	// CaseTitles is optional and only used for display.
	CaseTitles map[string]string `json:"case_titles,omitempty"`
	// SetID names the set whose key the runner already holds.
	SetID     string   `json:"set_id"`
	Running   []string `json:"running"`
	FreeSlots int      `json:"free_slots"`
	// MeasuresResources is false for runners too old to report resources. Only the
	// configured limit applies to them.
	MeasuresResources bool `json:"measures_resources,omitempty"`
	// Resources is what was measured since the previous poll. Nil when nothing was yet.
	Resources *ResourceSample `json:"resources,omitempty"`
	// ResourceError says why measuring fails.
	ResourceError string `json:"resource_error,omitempty"`
	// Update is nil for runners that cannot update themselves.
	Update *UpdateReport `json:"update,omitempty"`
}

type Assignment struct {
	Lease          string  `json:"lease"`
	Case           string  `json:"case"`
	Harness        Harness `json:"harness"`
	Model          string  `json:"model"`
	Effort         string  `json:"effort"`
	TimeoutSeconds int     `json:"timeout_seconds"`
}

type PollResponse struct {
	SetID string `json:"set_id,omitempty"`
	// Key is present only when a new value was generated for this runner.
	Key         string       `json:"key,omitempty"`
	Assignments []Assignment `json:"assignments"`
	// Cancel lists leases the runner must stop.
	Cancel []string `json:"cancel"`
	// Update is set while the runner should have another version.
	Update *UpdateOrder `json:"update,omitempty"`
}

// AuthenticateRunner checks a runner token.
func (s *Service) AuthenticateRunner(token string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !hashMatches(s.doc.Runner.TokenHash, token) {
		return ErrRunnerUnknown
	}
	return nil
}

// Poll records the heartbeat, recovers lost work and hands out new tasks.
func (s *Service) Poll(ctx context.Context, request PollRequest) (PollResponse, error) {
	response := PollResponse{Assignments: []Assignment{}, Cancel: []string{}}
	if len(request.Cases) == 0 || len(request.Cases) > 1000 || request.SuiteRevision == "" {
		return response, fmt.Errorf("%w: the runner must report its suite", ErrInvalid)
	}
	titles := make(map[string]string, len(request.CaseTitles))
	for _, name := range request.Cases {
		if title := []rune(strings.TrimSpace(request.CaseTitles[name])); len(title) > 0 {
			titles[name] = string(title[:min(len(title), 300)])
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	runner := &s.doc.Runner
	dirty := runner.Host != request.Host || runner.Version != request.Version ||
		runner.SuiteRevision != request.SuiteRevision || !slices.Equal(runner.Cases, request.Cases) || !maps.Equal(runner.CaseTitles, titles)
	runner.Host, runner.Version = request.Host, request.Version
	runner.SuiteRevision, runner.Cases = request.SuiteRevision, slices.Clone(request.Cases)
	runner.CaseTitles = titles
	runner.LastSeenAt = s.options.Now().UTC()
	s.trackRunnerLocked(runner.LastSeenAt)

	set := s.activeLocked()
	if set != nil && set.SuiteRevision != runner.SuiteRevision {
		// Scores from two suites cannot be combined.
		s.endSetLocked(set, SetCancelled, "suite_changed")
		set, dirty = nil, true
	}
	leases := make(map[string]*Attempt)
	if set != nil {
		for index := range set.Attempts {
			attempt := &set.Attempts[index]
			if attempt.State != AttemptRunning {
				continue
			}
			lease := attempt.lease(set.ID)
			if !slices.Contains(request.Running, lease) {
				attempt.Outcome, attempt.Reason = OutcomeInvalid, ReasonRunnerLost
				attempt.EndedAt = runner.LastSeenAt
				s.finishLocked(ctx, set, attempt, nil)
				dirty = true
				continue
			}
			leases[lease] = attempt
		}
	}
	for _, lease := range request.Running {
		if _, live := leases[lease]; !live {
			response.Cancel = append(response.Cancel, lease)
		}
	}
	s.recordSampleLocked(request, leases, runner.LastSeenAt)
	if set != nil {
		if s.doc.Paused {
			s.parallel = Parallel{}
			dirty = s.setWaitLocked(set, nil) || dirty
		} else {
			dirty = s.startTasksLocked(ctx, set, request, &response) || dirty
		}
		response.SetID = set.ID
		busy := len(leases)+len(response.Assignments) > 0
		if busy && (s.doc.KeyHash == "" || request.SetID != set.ID) {
			key, err := newToken("sk-cpa-bench-")
			if err != nil {
				return response, err
			}
			s.doc.KeyHash, response.Key = hashToken(key), key
			dirty = true
		}
	}
	order, changed := s.updateRunnerLocked(request)
	response.Update, dirty = order, dirty || changed
	if dirty {
		if err := s.persistLocked(); err != nil {
			return PollResponse{}, err
		}
	} else {
		s.notifyLocked(StreamUpdate{})
	}
	return response, nil
}

// Report is the runner's result for one lease.
type Report struct {
	Lease      string  `json:"lease"`
	Outcome    Outcome `json:"outcome"`
	Reason     string  `json:"reason,omitempty"`
	SessionID  string  `json:"session_id,omitempty"`
	CLIVersion string  `json:"cli_version,omitempty"`
	AgentMS    int64   `json:"agent_ms,omitempty"`
	// Detail is a short explanation of an invalid result.
	Detail string `json:"detail,omitempty"`
	Scan   *Scan  `json:"scan,omitempty"`
}

// Report stores a result. Results for replaced leases are ignored.
func (s *Service) Report(report Report) error {
	switch report.Outcome {
	case OutcomePass, OutcomeFail:
		report.Reason = ""
	case OutcomeInvalid:
		if report.Reason != ReasonTimeout {
			report.Reason = ReasonRunnerError
		}
	default:
		return fmt.Errorf("%w: unknown outcome", ErrInvalid)
	}
	if len(report.SessionID) > 256 || len(report.CLIVersion) > 128 || report.AgentMS < 0 {
		return fmt.Errorf("%w: field out of range", ErrInvalid)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	set := s.activeLocked()
	if set == nil {
		return nil
	}
	parts := strings.Split(report.Lease, ":")
	if len(parts) != 3 || parts[0] != set.ID {
		return nil
	}
	id, err := strconv.Atoi(parts[1])
	if err != nil || id < 0 || id >= len(set.Attempts) {
		return nil
	}
	attempt := &set.Attempts[id]
	if attempt.State != AttemptRunning || attempt.lease(set.ID) != report.Lease {
		return nil
	}
	attempt.State = AttemptSettling
	attempt.Outcome, attempt.Reason = report.Outcome, report.Reason
	attempt.SessionID, attempt.CLIVersion, attempt.AgentMS = report.SessionID, report.CLIVersion, report.AgentMS
	if detail := []rune(report.Detail); len(detail) > 0 {
		attempt.Detail = string(detail[:min(len(detail), 300)])
	}
	attempt.Scan = report.Scan.clean()
	attempt.EndedAt = s.options.Now().UTC()
	attempt.Resources = s.live.finishTry(report.Lease)
	return s.persistLocked()
}

// clean drops findings this version does not know and limits what is stored.
func (s *Scan) clean() *Scan {
	if s == nil {
		return nil
	}
	cleaned := &Scan{Findings: []Finding{}}
	for _, finding := range s.Findings {
		if slices.Contains(findingKinds, finding.Kind) && finding.Count > 0 && len(cleaned.Findings) < len(findingKinds) {
			example := []rune(finding.Example)
			finding.Example = string(example[:min(len(example), 300)])
			cleaned.Findings = append(cleaned.Findings, finding)
		}
	}
	return cleaned
}

func (s *Service) refreshPublic(ctx context.Context) {
	now := s.options.Now()
	s.mu.Lock()
	due := s.options.HTTPClient != nil && len(s.doc.Settings.Models) > 0 && !now.Before(s.nextFetch) &&
		now.Sub(s.doc.PublicAt) >= publicFeedInterval
	if due {
		s.nextFetch = now.Add(publicFeedRetry)
	}
	s.mu.Unlock()
	if !due {
		return
	}
	fetchCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	scores, err := fetchPublicScores(fetchCtx, s.options.HTTPClient, PublicFeedURL)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.fetchErr = err.Error()
		log.WithError(err).Warn("failed to refresh public benchmark scores")
		return
	}
	s.fetchErr = ""
	s.doc.Public = mergePublicScores(s.doc.Public, scores, now)
	s.doc.PublicAt = now.UTC()
	s.saveLocked()
}

// TargetProgress counts one target's attempts in the active set.
type TargetProgress struct {
	Target  Target `json:"target"`
	Total   int    `json:"total"`
	Done    int    `json:"done"`
	Running int    `json:"running"`
	Passed  int    `json:"passed"`
	Failed  int    `json:"failed"`
	Invalid int    `json:"invalid"`
	// Skipped is the part of Invalid given up before a try could start.
	Skipped int `json:"skipped"`
	// State is one of the Target* constants.
	State    string     `json:"state"`
	RetryAt  *time.Time `json:"retry_at"`
	Estimate *Estimate  `json:"estimate"`
}

type ActiveSet struct {
	ID        string           `json:"id"`
	Trigger   string           `json:"trigger"`
	StartedAt time.Time        `json:"started_at"`
	Total     int              `json:"total"`
	Done      int              `json:"done"`
	CostUSD   float64          `json:"cost_usd"`
	Targets   []TargetProgress `json:"targets"`
	Wait      *Wait            `json:"wait"`
	Parallel  Parallel         `json:"parallel"`
	Estimate  *Estimate        `json:"estimate"`
}

type RunnerStatus struct {
	Configured    bool       `json:"configured"`
	Online        bool       `json:"online"`
	LastSeenAt    *time.Time `json:"last_seen_at"`
	Host          string     `json:"host"`
	Version       string     `json:"version"`
	SuiteRevision string     `json:"suite_revision"`
	TaskCount     int        `json:"task_count"`
	// WantedVersion is the runner version this CPA was built with. Empty when unknown.
	WantedVersion string `json:"wanted_version"`
	SelfUpdates   bool   `json:"self_updates"`
	// Update is nil when nothing is being updated.
	Update *RunnerUpdate `json:"update"`
}

// Status is everything the setup page shows.
type Status struct {
	Settings  Settings     `json:"settings"`
	Paused    bool         `json:"paused"`
	NextRunAt *time.Time   `json:"next_run_at"`
	Active    *ActiveSet   `json:"active"`
	Runner    RunnerStatus `json:"runner"`
	KeyActive bool         `json:"key_active"`
}

func optionalTime(value time.Time) *time.Time {
	if value.IsZero() {
		return nil
	}
	return &value
}

func (s *Service) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	runner := s.doc.Runner
	settings := s.doc.Settings
	settings.Models = slices.Clone(settings.Models)
	status := Status{Settings: settings, Paused: s.doc.Paused, NextRunAt: optionalTime(s.doc.NextRunAt), KeyActive: s.doc.KeyHash != "",
		Runner: RunnerStatus{Configured: runner.TokenHash != "", LastSeenAt: optionalTime(runner.LastSeenAt), Host: runner.Host,
			Version: runner.Version, SuiteRevision: runner.SuiteRevision, TaskCount: len(runner.Cases), WantedVersion: s.release.version, SelfUpdates: runner.SelfUpdates,
			Online: s.runnerOnlineLocked(s.options.Now())}}
	if runner.Update != nil {
		update := *runner.Update
		status.Runner.Update = &update
	}
	set := s.activeLocked()
	if set == nil {
		return status
	}
	active := &ActiveSet{ID: set.ID, Trigger: set.Trigger, StartedAt: set.StartedAt, Total: len(set.Attempts), CostUSD: float64(set.costNanoUSD()) / 1e9,
		Parallel: s.parallel}
	if set.Wait != nil {
		wait := *set.Wait
		active.Wait = &wait
	}
	active.Parallel.Running, active.Parallel.Limit = 0, set.Concurrency
	estimates, whole := s.estimateLocked(set)
	active.Estimate = whole
	for _, target := range set.Targets {
		progress := TargetProgress{Target: target}
		for index := range set.Attempts {
			attempt := &set.Attempts[index]
			if attempt.TargetID != target.ID {
				continue
			}
			progress.Total++
			switch attempt.State {
			case AttemptRunning:
				active.Parallel.Running++
				progress.Running++
			case AttemptSettling:
				progress.Running++
			case AttemptDone:
				progress.Done++
				switch attempt.Outcome {
				case OutcomePass:
					progress.Passed++
				case OutcomeFail:
					progress.Failed++
				default:
					progress.Invalid++
					if attempt.skipped() {
						progress.Skipped++
					}
				}
			}
		}
		active.Done += progress.Done
		progress.Estimate = estimates[target.ID]
		state := s.models[target.modelKey()]
		switch {
		case progress.Done == progress.Total:
			progress.State = TargetDone
		case progress.Running > 0:
			progress.State = TargetRunning
		case state != nil && state.info.State == Unavailable:
			progress.State, progress.RetryAt = TargetPostponed, optionalTime(state.info.RetryAt)
		default:
			progress.State = TargetPending
		}
		active.Targets = append(active.Targets, progress)
	}
	status.Active = active
	return status
}

// TargetHistory carries the drop check and public reference for one target.
type TargetHistory struct {
	Target     Target     `json:"target"`
	Assessment Assessment `json:"assessment"`
	// PublicLabel names the matching published tracker, when there is one.
	PublicLabel string `json:"public_label,omitempty"`
}

type Results struct {
	Sets             []SetResult     `json:"sets"`
	Targets          []TargetHistory `json:"targets"`
	Public           []PublicScore   `json:"public_scores"`
	PublicFetchedAt  *time.Time      `json:"public_fetched_at"`
	PublicError      string          `json:"public_error,omitempty"`
	PublicSource     string          `json:"public_source"`
	PublicSourceURL  string          `json:"public_source_url"`
	PublicSuiteTasks int             `json:"public_suite_tasks"`
	DropPercent      int             `json:"drop_percent"`
	// CaseTitles says what each task asks for, by case name.
	CaseTitles map[string]string `json:"case_titles"`
}

// Results returns set summaries, oldest first.
func (s *Service) Results() Results {
	s.mu.Lock()
	defer s.mu.Unlock()
	results := Results{Sets: make([]SetResult, 0, len(s.doc.Sets)), Targets: []TargetHistory{}, Public: []PublicScore{},
		PublicFetchedAt: optionalTime(s.doc.PublicAt), PublicError: s.fetchErr, PublicSource: "MarginLab (marginlab.ai)",
		PublicSourceURL: "https://marginlab.ai", PublicSuiteTasks: MaxTaskCount, DropPercent: s.doc.Settings.DropPercent}
	targets := make([]Target, 0)
	seen := make(map[string]struct{})
	add := func(target Target) {
		if _, exists := seen[target.ID]; !exists {
			seen[target.ID] = struct{}{}
			targets = append(targets, target)
		}
	}
	for _, target := range s.doc.Settings.targets(false) {
		add(target)
	}
	for _, set := range s.doc.Sets {
		results.Sets = append(results.Sets, summarizeSet(set))
		for _, target := range set.Targets {
			add(target)
		}
	}
	for _, target := range targets {
		history := TargetHistory{Target: target, Assessment: s.assessLocked(target.ID)}
		for _, score := range s.doc.Public {
			if publicLabelMatches(score.Label, target) {
				history.PublicLabel = score.Label
			}
		}
		results.Targets = append(results.Targets, history)
	}
	results.CaseTitles = make(map[string]string, len(s.doc.Runner.CaseTitles))
	maps.Copy(results.CaseTitles, s.doc.Runner.CaseTitles)
	results.Public = append(results.Public, s.doc.Public...)
	return results
}

// assessLocked compares sets that ran the same tasks as the newest one. A set that is
// still running counts once every task of this target is done.
func (s *Service) assessLocked(id string) Assessment {
	var scores []Score
	var reference *Set
	for index := len(s.doc.Sets) - 1; index >= 0; index-- {
		set := s.doc.Sets[index]
		if (set.State != SetCompleted && set.State != SetRunning) || set.target(id).ID == "" {
			continue
		}
		result := summarizeTarget(set, set.target(id))
		if result.Graded+result.Invalid < result.Planned {
			continue
		}
		if reference == nil {
			reference = set
		}
		if set.SuiteRevision != reference.SuiteRevision || set.TaskCount != reference.TaskCount {
			continue
		}
		if result.Graded*2 >= result.Planned {
			scores = append(scores, result.Score)
		}
	}
	slices.Reverse(scores)
	return assess(scores, s.doc.Settings.DropPercent)
}
