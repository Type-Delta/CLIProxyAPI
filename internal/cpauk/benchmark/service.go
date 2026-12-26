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
	attemptTimeout  = 30 * time.Minute
	maxStoreBytes   = 256 << 20
	// keptSets bounds the history, over a year and a half of runs every three days.
	keptSets = 200
	// skipAfter is how long a model must stay without a usable credential before it
	// is skipped, so a restart or token refresh does not drop it.
	skipAfter = 2 * time.Minute
)

var (
	ErrInvalid       = errors.New("invalid benchmark request")
	ErrConflict      = errors.New("benchmark state conflict")
	ErrRunnerUnknown = errors.New("benchmark runner token is invalid")
)

// UsageReader sums CPA's own records for one benchmark session. An empty session
// ID covers every benchmark request in the period.
type UsageReader func(ctx context.Context, sessionID string, start, end time.Time) (Usage, error)

// Options connects the service to the rest of CPA.
type Options struct {
	// Path is the JSON state file. Empty keeps state in memory.
	Path  string
	Usage UsageReader
	// EnsureKey creates the managed client key entry when it is missing.
	EnsureKey func() error
	// Availability reports whether a credential within policy can serve the model.
	// It runs with the service locked. Nil means every model is available.
	Availability func(ctx context.Context, model string, policy *Policy) Availability
	// HTTPClient fetches the public feed. Nil disables fetching.
	HTTPClient *http.Client
	Now        func() time.Time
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
	// AvailableSoon means a short cooldown or a full load limit is in the way.
	AvailableSoon
	Unavailable
)

// Policy limits which credentials the live benchmark key may use.
type Policy struct {
	Providers []string
	Excluded  []string
}

// Service owns benchmark settings, the active set and its history.
type Service struct {
	mu        sync.Mutex
	options   Options
	doc       document
	keyHash   atomic.Pointer[string]
	policy    atomic.Pointer[Policy]
	nextFetch time.Time
	fetchErr  string
	wake      chan struct{}
	// blockedModel has had no usable credential since blockedSince.
	blockedModel string
	blockedSince time.Time
}

func New(options Options) (*Service, error) {
	if options.Now == nil {
		options.Now = time.Now
	}
	service := &Service{options: options, doc: document{SchemaVersion: 1, Settings: defaultSettings()}, wake: make(chan struct{}, 1)}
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
	directory := filepath.Dir(s.options.Path)
	if err = os.MkdirAll(directory, 0o700); err != nil {
		return fmt.Errorf("create benchmark directory: %w", err)
	}
	temporary, err := os.CreateTemp(directory, ".benchmarks-*")
	if err != nil {
		return fmt.Errorf("create benchmark temporary file: %w", err)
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
		err = os.Rename(name, s.options.Path)
	}
	if err != nil {
		_ = os.Remove(name)
		return fmt.Errorf("write benchmark state: %w", err)
	}
	return nil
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
	policy := &Policy{}
	if set := s.activeLocked(); set != nil {
		policy.Excluded = set.Excluded
		for index := range set.Attempts {
			attempt := &set.Attempts[index]
			if attempt.State == AttemptRunning {
				policy.Providers = set.target(attempt.TargetID).Providers
				break
			}
		}
	}
	s.policy.Store(policy)
}

// KeyValid reports whether token is the current benchmark key.
func (s *Service) KeyValid(token string) bool {
	if s == nil || token == "" {
		return false
	}
	hash := s.keyHash.Load()
	return hash != nil && *hash != "" && hashMatches(*hash, token)
}

// Policy returns the credential limits of the task running now.
func (s *Service) Policy() *Policy { return s.policy.Load() }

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
	s.refreshPublic(ctx)
}

// settle joins reported attempts with CPA's usage records.
func (s *Service) settle(ctx context.Context) {
	type job struct {
		setID, session string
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
				jobs = append(jobs, job{set.ID, attempt.SessionID, attempt.ID, attempt.Tries, attempt.StartedAt, attempt.EndedAt,
					!set.target(attempt.TargetID).Harness.sendsSessionID()})
			}
		}
	}
	s.mu.Unlock()
	for _, item := range jobs {
		var usage *Usage
		if s.options.Usage != nil && (item.session != "" || item.byTime) {
			start, end, session := item.start.Add(-time.Minute), item.end.Add(time.Minute), item.session
			if item.byTime {
				start, end, session = item.start, item.end, ""
			}
			readCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			read, err := s.options.Usage(readCtx, session, start, end)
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
				finishAttempt(attempt, usage)
				s.saveLocked()
			}
		}
		s.mu.Unlock()
	}
}

// finishAttempt decides the final outcome. A failed answer only counts against
// the model when its last request succeeded; otherwise the provider cut it off.
func finishAttempt(attempt *Attempt, usage *Usage) {
	attempt.Usage = usage
	if attempt.Outcome != OutcomePass && usage != nil {
		switch {
		case usage.Requests == 0:
			attempt.Outcome, attempt.Reason = OutcomeInvalid, ReasonNoRequests
		case usage.LastRequestFailed:
			attempt.Outcome, attempt.Reason = OutcomeInvalid, ReasonProviderError
		}
	}
	if attempt.Outcome == OutcomeInvalid && attempt.Reason != ReasonTimeout && attempt.Tries < maxTries {
		retryAttempt(attempt)
		return
	}
	attempt.State = AttemptDone
}

func retryAttempt(attempt *Attempt) {
	discarded := *attempt
	discarded.State, discarded.Discarded = AttemptDone, nil
	*attempt = Attempt{ID: attempt.ID, TargetID: attempt.TargetID, Case: attempt.Case, Repeat: attempt.Repeat,
		State: AttemptPending, Tries: attempt.Tries, Discarded: append(attempt.Discarded, discarded)}
}

// advance ends finished sets, disables idle keys and starts due schedules.
func (s *Service) advance() {
	now := s.options.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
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
		case s.doc.KeyHash != "" && (now.Sub(s.doc.Runner.LastSeenAt) > runnerLostAfter || (s.doc.Paused && running == 0)):
			s.doc.KeyHash = ""
		default:
			return
		}
		s.saveLocked()
		return
	}
	if s.doc.Paused || s.doc.NextRunAt.IsZero() || now.Before(s.doc.NextRunAt) || len(s.doc.Runner.Cases) == 0 {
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
	set.State, set.Reason, set.EndedAt = state, reason, s.options.Now().UTC()
	s.doc.KeyHash = ""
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
	if s.options.EnsureKey != nil {
		if err := s.options.EnsureKey(); err != nil {
			return err
		}
	}
	settings, now := s.doc.Settings, s.options.Now().UTC()
	// The suite's order is fixed and already mixes its repositories, so the
	// first N tasks give every set the same comparable subset.
	cases := s.doc.Runner.Cases[:min(settings.TaskCount, len(s.doc.Runner.Cases))]
	set := &Set{ID: now.Format("20060102T150405Z"), Trigger: trigger, State: SetRunning, StartedAt: now,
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

	set := s.activeLocked()
	if set != nil && set.SuiteRevision != runner.SuiteRevision {
		// Scores from two suites cannot be combined.
		s.endSetLocked(set, SetCancelled, "suite_changed")
		set, dirty = nil, true
	}
	leases := make(map[string]struct{})
	runningTarget, running := "", 0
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
				finishAttempt(attempt, nil)
				dirty = true
				continue
			}
			leases[lease] = struct{}{}
			runningTarget = attempt.TargetID
			running++
		}
	}
	for _, lease := range request.Running {
		if _, live := leases[lease]; !live {
			response.Cancel = append(response.Cancel, lease)
		}
	}
	if set != nil && !s.doc.Paused {
		slots, checked := min(request.FreeSlots, set.Concurrency-running), ""
		for index := range set.Attempts {
			if slots <= 0 {
				break
			}
			attempt := &set.Attempts[index]
			if attempt.State != AttemptPending {
				continue
			}
			// The credential policy follows the running target, so targets never overlap.
			if runningTarget != "" && attempt.TargetID != runningTarget {
				break
			}
			target := set.target(attempt.TargetID)
			if model := targetID(target.Model, target.Providers, ""); model != checked {
				if !s.modelReadyLocked(ctx, set, target, model) {
					if attempt.State == AttemptPending {
						break
					}
					dirty = true
					continue
				}
				checked = model
			}
			if !target.Harness.sendsSessionID() && running+len(response.Assignments) > 0 {
				break
			}
			runningTarget = attempt.TargetID
			attempt.State, attempt.StartedAt = AttemptRunning, runner.LastSeenAt
			attempt.Tries++
			response.Assignments = append(response.Assignments, Assignment{Lease: attempt.lease(set.ID), Case: attempt.Case,
				Harness: target.Harness, Model: target.Model, Effort: target.Effort, TimeoutSeconds: int(attemptTimeout / time.Second)})
			slots--
			dirty = true
		}
	}
	if set != nil {
		response.SetID = set.ID
		busy := running+len(response.Assignments) > 0
		if busy && (s.doc.KeyHash == "" || request.SetID != set.ID) {
			key, err := newToken("sk-cpa-bench-")
			if err != nil {
				return response, err
			}
			s.doc.KeyHash, response.Key = hashToken(key), key
			dirty = true
		}
	}
	if dirty {
		if err := s.persistLocked(); err != nil {
			return PollResponse{}, err
		}
	}
	return response, nil
}

// modelReadyLocked reports whether the target's model can be tested now. A model that
// stays without a usable credential loses its remaining tasks at every effort.
func (s *Service) modelReadyLocked(ctx context.Context, set *Set, target Target, model string) bool {
	state := Available
	if s.options.Availability != nil {
		state = s.options.Availability(ctx, target.Model, &Policy{Providers: target.Providers, Excluded: set.Excluded})
	}
	if state != Unavailable {
		s.blockedModel = ""
		return state == Available
	}
	now := s.options.Now()
	if s.blockedModel != model {
		s.blockedModel, s.blockedSince = model, now
	}
	if now.Sub(s.blockedSince) < skipAfter {
		return false
	}
	s.blockedModel = ""
	for index := range set.Attempts {
		attempt := &set.Attempts[index]
		if other := set.target(attempt.TargetID); attempt.State == AttemptPending && targetID(other.Model, other.Providers, "") == model {
			attempt.State, attempt.Outcome, attempt.Reason, attempt.EndedAt = AttemptDone, OutcomeInvalid, ReasonNoCredential, now.UTC()
		}
	}
	log.WithFields(log.Fields{"model": target.Model, "providers": target.Providers}).Warn("benchmark skipped a model without a usable credential")
	s.wakeUp()
	return false
}

// Report is the runner's result for one lease.
type Report struct {
	Lease      string  `json:"lease"`
	Outcome    Outcome `json:"outcome"`
	Reason     string  `json:"reason,omitempty"`
	SessionID  string  `json:"session_id,omitempty"`
	CLIVersion string  `json:"cli_version,omitempty"`
	AgentMS    int64   `json:"agent_ms,omitempty"`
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
	attempt.EndedAt = s.options.Now().UTC()
	return s.persistLocked()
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
	// Skipped is the part of Invalid given up because no credential was usable.
	Skipped int `json:"skipped"`
}

type ActiveSet struct {
	ID            string           `json:"id"`
	Trigger       string           `json:"trigger"`
	StartedAt     time.Time        `json:"started_at"`
	CurrentTarget string           `json:"current_target"`
	Total         int              `json:"total"`
	Done          int              `json:"done"`
	CostUSD       float64          `json:"cost_usd"`
	Targets       []TargetProgress `json:"targets"`
}

type RunnerStatus struct {
	Configured    bool       `json:"configured"`
	Online        bool       `json:"online"`
	LastSeenAt    *time.Time `json:"last_seen_at"`
	Host          string     `json:"host"`
	Version       string     `json:"version"`
	SuiteRevision string     `json:"suite_revision"`
	TaskCount     int        `json:"task_count"`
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
			Version: runner.Version, SuiteRevision: runner.SuiteRevision, TaskCount: len(runner.Cases),
			Online: !runner.LastSeenAt.IsZero() && s.options.Now().Sub(runner.LastSeenAt) <= runnerOnlineWindow}}
	set := s.activeLocked()
	if set == nil {
		return status
	}
	active := &ActiveSet{ID: set.ID, Trigger: set.Trigger, StartedAt: set.StartedAt, Total: len(set.Attempts), CostUSD: float64(set.costNanoUSD()) / 1e9}
	for _, target := range set.Targets {
		progress := TargetProgress{Target: target}
		for index := range set.Attempts {
			attempt := &set.Attempts[index]
			if attempt.TargetID != target.ID {
				continue
			}
			progress.Total++
			switch attempt.State {
			case AttemptRunning, AttemptSettling:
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
		if active.CurrentTarget == "" && progress.Done < progress.Total {
			active.CurrentTarget = target.ID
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

// assessLocked compares completed sets that ran the same tasks as the newest one.
func (s *Service) assessLocked(id string) Assessment {
	var scores []Score
	var reference *Set
	for index := len(s.doc.Sets) - 1; index >= 0; index-- {
		set := s.doc.Sets[index]
		if set.State != SetCompleted || set.target(id).ID == "" {
			continue
		}
		if reference == nil {
			reference = set
		}
		if set.SuiteRevision != reference.SuiteRevision || set.TaskCount != reference.TaskCount {
			continue
		}
		if result := summarizeTarget(set, set.target(id)); result.Graded*2 >= result.Planned {
			scores = append(scores, result.Score)
		}
	}
	slices.Reverse(scores)
	return assess(scores, s.doc.Settings.DropPercent)
}
