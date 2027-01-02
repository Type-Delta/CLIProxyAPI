package auth

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

const (
	AttributeLoadLimit = "load_limit"
	AttributeLoadPool  = "load_pool"
	ErrorCodeLoadLimit = "load_limit"
)

// LoadLimitConfig holds provider-neutral concurrency and requests-per-minute
// settings. A non-positive value means explicit unlimited. Pointer fields
// preserve the difference between an explicit setting and an omitted setting
// so provider defaults can apply independently per dimension.
type LoadLimitConfig struct {
	MaxConcurrent *int `yaml:"max-concurrent,omitempty" json:"max-concurrent,omitempty"`
	MaxRPM        *int `yaml:"max-rpm,omitempty" json:"max-rpm,omitempty"`
}

// wrapLoadLimitStreamResult forwards stream chunks and releases the load slot
// when the upstream stream ends, errors or the request context is cancelled.
// Upstream is read independently of the consumer, queueing chunks the consumer
// has not taken yet, so a slow or abandoned consumer cannot hold the slot after
// the upstream request has finished.
func wrapLoadLimitStreamResult(ctx context.Context, result *cliproxyexecutor.StreamResult, lease *loadLimitLease) *cliproxyexecutor.StreamResult {
	if lease == nil {
		return result
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if result == nil || result.Chunks == nil {
		lease.release()
		return result
	}
	out := make(chan cliproxyexecutor.StreamChunk)
	go func() {
		defer close(out)
		defer lease.release()
		in := result.Chunks
		var queue []cliproxyexecutor.StreamChunk
		for in != nil || len(queue) > 0 {
			var send chan<- cliproxyexecutor.StreamChunk
			var head cliproxyexecutor.StreamChunk
			if len(queue) > 0 {
				send = out
				head = queue[0]
			}
			select {
			case <-ctx.Done():
				lease.release()
				if in != nil {
					for range in {
					}
				}
				return
			case chunk, ok := <-in:
				if !ok {
					in = nil
					lease.release()
					continue
				}
				if chunk.Err != nil {
					lease.release()
				}
				queue = append(queue, chunk)
			case send <- head:
				queue[0] = cliproxyexecutor.StreamChunk{}
				queue = queue[1:]
			}
		}
	}()
	return &cliproxyexecutor.StreamResult{Headers: result.Headers, Chunks: out}
}

type loadLimitSettings struct {
	limit          int
	configured     bool
	defaulted      bool
	poolKey        string
	rpmLimit       int
	rpmConfigured  bool
	rpmDefaulted   bool
	rpmPoolKey     string
	rpmFixedMinute bool
}

type loadLimitedAffinityKey struct{}

func isLoadLimitedAffinity(ctx context.Context, authID string) bool {
	if ctx == nil {
		return false
	}
	ids, _ := ctx.Value(loadLimitedAffinityKey{}).(map[string]struct{})
	_, ok := ids[authID]
	return ok
}

func (m *Manager) withLoadLimitedAffinity(ctx context.Context, auths []*Auth) context.Context {
	ids := make(map[string]struct{})
	for _, auth := range auths {
		if m.loadLimitBlocked(auth) {
			ids[auth.ID] = struct{}{}
		}
	}
	if len(ids) == 0 {
		return ctx
	}
	return context.WithValue(ctx, loadLimitedAffinityKey{}, ids)
}

func publicLoadPool(poolKey string) string {
	if strings.HasPrefix(poolKey, "auth:") {
		return ""
	}
	return poolKey
}

type loadLimitPool struct {
	count  int
	member map[string]int
}

type rpmHit struct {
	at     time.Time
	authID string
}

type rpmLimitPool struct {
	fixedMinute    bool
	hits           []rpmHit
	exhaustedUntil time.Time
}

type loadLimitTracker struct {
	mu       sync.Mutex
	pools    map[string]*loadLimitPool
	rpmPools map[string]*rpmLimitPool
	notify   chan struct{}
}

type loadLimitLease struct {
	tracker *loadLimitTracker
	poolKey string
	authID  string
	once    sync.Once
}

func (m *Manager) acquireExecutionLoad(auth *Auth) (*loadLimitLease, bool) {
	lease, ok := m.acquireLoadLimit(auth)
	if !ok {
		return nil, false
	}
	return lease, true
}

func isLoadLimitError(err error) bool {
	var authErr *Error
	return errors.As(err, &authErr) && authErr != nil && authErr.Code == ErrorCodeLoadLimit
}

type LoadLimitStatus struct {
	InFlight          int    `json:"load_in_flight"`
	InFlightSelf      int    `json:"load_in_flight_self"`
	EffectiveLimit    int    `json:"load_limit"`
	Explicit          bool   `json:"load_limit_explicit"`
	Default           bool   `json:"load_limit_default"`
	MemberLimit       int    `json:"-"`
	Source            string `json:"load_limit_source"`
	Pool              string `json:"load_pool"`
	RPMUsed           int    `json:"load_rpm_used"`
	RPMUsedSelf       int    `json:"load_rpm_used_self"`
	RPMEffectiveLimit int    `json:"load_rpm_limit"`
	RPMExplicit       bool   `json:"load_rpm_limit_explicit"`
	RPMDefault        bool   `json:"load_rpm_limit_default"`
	RPMMemberLimit    int    `json:"-"`
	RPMSource         string `json:"load_rpm_limit_source"`
	RPMPool           string `json:"load_rpm_pool"`
}

// ExplicitConfigMap returns the wire map of explicitly configured load-limit fields.
func (s LoadLimitStatus) ExplicitConfigMap() map[string]int {
	if !s.Explicit && !s.RPMExplicit {
		return nil
	}
	out := make(map[string]int, 2)
	if s.Explicit {
		out["max_concurrent"] = s.MemberLimit
	}
	if s.RPMExplicit {
		out["max_rpm"] = s.RPMMemberLimit
	}
	return out
}

func newLoadLimitTracker() *loadLimitTracker {
	return &loadLimitTracker{
		pools:    make(map[string]*loadLimitPool),
		rpmPools: make(map[string]*rpmLimitPool),
		notify:   make(chan struct{}),
	}
}

func (t *loadLimitTracker) poolLocked(key string) *loadLimitPool {
	p := t.pools[key]
	if p == nil {
		p = &loadLimitPool{member: make(map[string]int)}
		t.pools[key] = p
	}
	return p
}

func (t *loadLimitTracker) rpmPoolLocked(key string, fixedMinute bool) *rpmLimitPool {
	if t.rpmPools == nil {
		t.rpmPools = make(map[string]*rpmLimitPool)
	}
	p := t.rpmPools[key]
	if p == nil {
		p = &rpmLimitPool{fixedMinute: fixedMinute}
		t.rpmPools[key] = p
	} else {
		p.fixedMinute = fixedMinute
	}
	return p
}

func pruneRPMPoolLocked(p *rpmLimitPool, now time.Time) {
	if p == nil {
		return
	}
	if !p.exhaustedUntil.IsZero() && !p.exhaustedUntil.After(now) {
		p.exhaustedUntil = time.Time{}
	}
	if len(p.hits) == 0 {
		return
	}
	var cutoff time.Time
	if p.fixedMinute {
		cutoff = now.UTC().Truncate(time.Minute)
	} else {
		cutoff = now.Add(-time.Minute)
	}
	keep := 0
	for _, hit := range p.hits {
		if p.fixedMinute {
			if !hit.at.Before(cutoff) {
				p.hits[keep] = hit
				keep++
			}
		} else if hit.at.After(cutoff) {
			p.hits[keep] = hit
			keep++
		}
	}
	clear(p.hits[keep:])
	p.hits = p.hits[:keep]
}

type countTokensOperationContextKey struct{}

func withCountTokensOperation(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, countTokensOperationContextKey{}, true)
}

func isCountTokensOperationContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(countTokensOperationContextKey{}).(bool)
	return v
}

type loadLimitWaitError struct {
	err     *Error
	resetAt time.Time
}

func (e *loadLimitWaitError) Error() string {
	if e == nil || e.err == nil {
		return ""
	}
	return e.err.Error()
}

func (e *loadLimitWaitError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func newLoadLimitError(resetAt time.Time) error {
	base := &Error{
		Code:       ErrorCodeLoadLimit,
		Message:    "all credentials are at their load limit",
		Retryable:  true,
		HTTPStatus: http.StatusTooManyRequests,
	}
	if resetAt.IsZero() {
		return base
	}
	return &loadLimitWaitError{err: base, resetAt: resetAt}
}

func loadLimitResetAtFromError(err error) time.Time {
	var waitErr *loadLimitWaitError
	if errors.As(err, &waitErr) && waitErr != nil {
		return waitErr.resetAt
	}
	return time.Time{}
}

func (t *loadLimitTracker) rpmStateLocked(poolKey, authID string, now time.Time) (int, int, bool, time.Time, time.Time) {
	if t == nil || poolKey == "" {
		return 0, 0, false, time.Time{}, time.Time{}
	}
	p := t.rpmPools[poolKey]
	if p == nil {
		return 0, 0, false, time.Time{}, time.Time{}
	}
	pruneRPMPoolLocked(p, now)
	if len(p.hits) == 0 && p.exhaustedUntil.IsZero() {
		delete(t.rpmPools, poolKey)
		return 0, 0, false, time.Time{}, time.Time{}
	}
	self := 0
	var earliestSelf time.Time
	for _, hit := range p.hits {
		if hit.authID == authID {
			self++
			if earliestSelf.IsZero() || hit.at.Before(earliestSelf) {
				earliestSelf = hit.at
			}
		}
	}
	exhausted := p.exhaustedUntil.After(now)
	var poolReset, selfReset time.Time
	if exhausted {
		poolReset = p.exhaustedUntil
		selfReset = p.exhaustedUntil
	} else {
		if len(p.hits) > 0 {
			if p.fixedMinute {
				poolReset = now.UTC().Truncate(time.Minute).Add(time.Minute)
			} else {
				poolReset = p.hits[0].at.Add(time.Minute)
			}
		}
		if self > 0 {
			if p.fixedMinute {
				selfReset = now.UTC().Truncate(time.Minute).Add(time.Minute)
			} else if !earliestSelf.IsZero() {
				selfReset = earliestSelf.Add(time.Minute)
			}
		}
	}
	return len(p.hits), self, exhausted, poolReset, selfReset
}

func (t *loadLimitTracker) rpmCountLocked(poolKey, authID string, now time.Time) (int, int, bool) {
	total, self, exhausted, _, _ := t.rpmStateLocked(poolKey, authID, now)
	return total, self, exhausted
}

func (t *loadLimitTracker) rpmState(poolKey, authID string, now time.Time) (int, int, bool, time.Time, time.Time) {
	if t == nil {
		return 0, 0, false, time.Time{}, time.Time{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.rpmStateLocked(poolKey, authID, now)
}

func (t *loadLimitTracker) rpmCount(poolKey, authID string, now time.Time) (int, int, bool) {
	if t == nil {
		return 0, 0, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.rpmCountLocked(poolKey, authID, now)
}

func (t *loadLimitTracker) markRPMExhausted(poolKey string, fixedMinute bool, until time.Time) {
	if t == nil || poolKey == "" {
		return
	}
	now := timeNow()
	if !until.After(now) {
		return
	}
	t.mu.Lock()
	p := t.rpmPoolLocked(poolKey, fixedMinute)
	pruneRPMPoolLocked(p, now)
	if until.After(p.exhaustedUntil) {
		p.exhaustedUntil = until
	}
	close(t.notify)
	t.notify = make(chan struct{})
	t.mu.Unlock()
}

func (t *loadLimitTracker) nextRPMWake(now time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	var earliest time.Time
	for key, p := range t.rpmPools {
		pruneRPMPoolLocked(p, now)
		if len(p.hits) == 0 && p.exhaustedUntil.IsZero() {
			delete(t.rpmPools, key)
			continue
		}
		var candidate time.Time
		if p.exhaustedUntil.After(now) {
			candidate = p.exhaustedUntil
		} else if len(p.hits) > 0 {
			if p.fixedMinute {
				candidate = now.UTC().Truncate(time.Minute).Add(time.Minute)
			} else {
				candidate = p.hits[0].at.Add(time.Minute)
			}
		}
		if candidate.After(now) && (earliest.IsZero() || candidate.Before(earliest)) {
			earliest = candidate
		}
	}
	return earliest
}

func (t *loadLimitTracker) acquireConcurrency(authID, poolKey string, memberLimit, poolLimit int) (*loadLimitLease, bool) {
	if t == nil || authID == "" {
		return nil, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.poolLocked(poolKey)
	if memberLimit > 0 && p.member[authID] >= memberLimit {
		return nil, false
	}
	if poolLimit > 0 && p.count >= poolLimit {
		return nil, false
	}
	p.count++
	p.member[authID]++
	return &loadLimitLease{tracker: t, poolKey: poolKey, authID: authID}, true
}

func rpmBlockReset(rpmTotal, rpmSelf int, rpmExhausted bool, poolReset, selfReset time.Time, rpmMemberLimit, rpmPoolLimit int, rpmConfigured bool) (bool, time.Time) {
	var resetAt time.Time
	blocked := false
	addReset := func(candidate time.Time) {
		if candidate.IsZero() {
			return
		}
		if resetAt.IsZero() || candidate.After(resetAt) {
			resetAt = candidate
		}
	}
	if rpmExhausted && (rpmMemberLimit > 0 || rpmPoolLimit > 0 || !rpmConfigured) {
		blocked = true
		addReset(poolReset)
	}
	if rpmMemberLimit > 0 && rpmSelf >= rpmMemberLimit {
		blocked = true
		addReset(selfReset)
	}
	if rpmPoolLimit > 0 && rpmTotal >= rpmPoolLimit {
		blocked = true
		addReset(poolReset)
	}
	return blocked, resetAt
}

func (t *loadLimitTracker) tryConsumeRPM(authID, rpmPoolKey string, rpmFixedMinute bool, rpmMemberLimit, rpmPoolLimit int, rpmConfigured bool, now time.Time) (bool, time.Time) {
	if t == nil || authID == "" || rpmPoolKey == "" {
		return true, time.Time{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	rpmTotal, rpmSelf, rpmExhausted, poolReset, selfReset := t.rpmStateLocked(rpmPoolKey, authID, now)
	if blocked, resetAt := rpmBlockReset(rpmTotal, rpmSelf, rpmExhausted, poolReset, selfReset, rpmMemberLimit, rpmPoolLimit, rpmConfigured); blocked {
		return false, resetAt
	}
	if rpmMemberLimit > 0 || rpmPoolLimit > 0 {
		rp := t.rpmPoolLocked(rpmPoolKey, rpmFixedMinute)
		rp.hits = append(rp.hits, rpmHit{at: now, authID: authID})
	}
	return true, time.Time{}
}

func (t *loadLimitTracker) recordRPMHit(authID, rpmPoolKey string, rpmFixedMinute bool, rpmMemberLimit, rpmPoolLimit int, now time.Time) {
	if t == nil || authID == "" || rpmPoolKey == "" || (rpmMemberLimit <= 0 && rpmPoolLimit <= 0) {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	rp := t.rpmPoolLocked(rpmPoolKey, rpmFixedMinute)
	pruneRPMPoolLocked(rp, now)
	rp.hits = append(rp.hits, rpmHit{at: now, authID: authID})
}

func (l *loadLimitLease) release() {
	if l == nil || l.tracker == nil {
		return
	}
	l.once.Do(func() {
		t := l.tracker
		t.mu.Lock()
		p := t.pools[l.poolKey]
		if p != nil {
			if p.count > 0 {
				p.count--
			}
			if p.member[l.authID] > 1 {
				p.member[l.authID]--
			} else {
				delete(p.member, l.authID)
			}
			close(t.notify)
			t.notify = make(chan struct{})
			if p.count == 0 {
				delete(t.pools, l.poolKey)
			}
		}
		t.mu.Unlock()
	})
}

func (t *loadLimitTracker) count(poolKey, authID string) (int, int, <-chan struct{}) {
	if t == nil {
		return 0, 0, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.pools[poolKey]
	if p == nil {
		return 0, 0, t.notify
	}
	return p.count, p.member[authID], t.notify
}

func normalizeOpenDesignTier(raw string) string {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	normalized = strings.ReplaceAll(normalized, "-", "_")
	normalized = strings.ReplaceAll(normalized, " ", "_")
	return normalized
}

func openDesignTierForAuth(auth *Auth) string {
	if auth == nil {
		return ""
	}
	tier := normalizeOpenDesignTier(stringValue(auth.Metadata, "tier"))
	if tier == "" {
		tier = normalizeOpenDesignTier(auth.Attributes["tier"])
	}
	return tier
}

func openDesignUserID(auth *Auth) string {
	if auth == nil {
		return ""
	}
	if userID := stringValue(auth.Metadata, "user_id"); userID != "" {
		return userID
	}
	return strings.TrimSpace(auth.Attributes["user_id"])
}

func openDesignEmail(auth *Auth) string {
	if auth == nil {
		return ""
	}
	if email := strings.ToLower(stringValue(auth.Metadata, "email")); email != "" {
		return email
	}
	if email := strings.ToLower(strings.TrimSpace(auth.Attributes["email"])); email != "" {
		return email
	}
	if label := strings.ToLower(strings.TrimSpace(auth.Label)); strings.Contains(label, "@") {
		return label
	}
	return ""
}

// openDesignAccountPoolKeyLocked resolves a canonical account RPM pool across
// all registered OpenDesign credentials so an email-only legacy credential and
// a sibling carrying both email and user_id share the same RPM bucket.
func (m *Manager) openDesignAccountPoolKeyLocked(auth *Auth) string {
	if auth == nil {
		return ""
	}
	userID := openDesignUserID(auth)
	email := openDesignEmail(auth)
	if userID == "" && email != "" && m != nil {
		var canonical string
		for _, member := range m.auths {
			if member == nil || !strings.EqualFold(strings.TrimSpace(member.Provider), "opendesign") {
				continue
			}
			if openDesignEmail(member) != email {
				continue
			}
			if memberUserID := openDesignUserID(member); memberUserID != "" {
				if canonical == "" || memberUserID < canonical {
					canonical = memberUserID
				}
			}
		}
		if canonical != "" {
			userID = canonical
		}
	}
	if userID != "" {
		return "opendesign:account:" + userID
	}
	if email != "" {
		return "opendesign:account:" + email
	}
	return ""
}

func (m *Manager) loadLimitSettings(auth *Auth) loadLimitSettings {
	if auth == nil {
		return loadLimitSettings{}
	}
	if m != nil {
		m.mu.RLock()
		defer m.mu.RUnlock()
	}
	return m.loadLimitSettingsLocked(auth)
}

func (m *Manager) loadLimitSettingsLocked(auth *Auth) loadLimitSettings {
	if auth == nil {
		return loadLimitSettings{}
	}
	cfg := loadLimitConfigFromAuth(auth)
	isOpenDesign := strings.EqualFold(strings.TrimSpace(auth.Provider), "opendesign")
	tier := ""
	if isOpenDesign {
		tier = openDesignTierForAuth(auth)
	}

	limit, explicit, defaulted := 0, false, false
	if cfg.MaxConcurrent != nil {
		limit, explicit = *cfg.MaxConcurrent, true
	} else if isOpenDesign {
		if value, ok := opendesignLoadDefaults[tier]; ok {
			limit, defaulted = value, true
		}
	}

	rpmLimit, rpmExplicit, rpmDefaulted := 0, false, false
	if cfg.MaxRPM != nil {
		rpmLimit, rpmExplicit = *cfg.MaxRPM, true
	} else if isOpenDesign {
		if value, ok := opendesignRPMDefaults[tier]; ok {
			rpmLimit, rpmDefaulted = value, true
		}
	}

	poolKey := stringValue(auth.Metadata, AttributeLoadPool)
	if poolKey == "" {
		poolKey = strings.TrimSpace(auth.Attributes[AttributeLoadPool])
	}
	if isOpenDesign {
		workspace := stringValue(auth.Metadata, "workspace_id")
		if workspace == "" {
			workspace = strings.TrimSpace(auth.Attributes["workspace_id"])
		}
		if workspace != "" {
			poolKey = "opendesign:" + workspace
		}
	}
	if poolKey == "" {
		poolKey = "auth:" + auth.ID
	}

	rpmPoolKey := poolKey
	rpmFixedMinute := false
	if isOpenDesign {
		rpmFixedMinute = true
		if accountPool := m.openDesignAccountPoolKeyLocked(auth); accountPool != "" {
			rpmPoolKey = accountPool
		}
	}

	return loadLimitSettings{
		limit:          limit,
		configured:     explicit,
		defaulted:      defaulted,
		poolKey:        poolKey,
		rpmLimit:       rpmLimit,
		rpmConfigured:  rpmExplicit,
		rpmDefaulted:   rpmDefaulted,
		rpmPoolKey:     rpmPoolKey,
		rpmFixedMinute: rpmFixedMinute,
	}
}

// Provider defaults live in one table so adding another provider does not
// change the generic gate. OpenDesign concurrency is workspace-scoped, while
// OpenDesign RPM is account/membership-scoped on fixed UTC minute boundaries.
var opendesignLoadDefaults = map[string]int{"go": 10, "plus": 20, "pro": 30, "max": 50}
var opendesignRPMDefaults = map[string]int{"go": 1, "ultra_200": 200, "ultra_300": 350, "ultra_400": 500}

func hasExplicitLoadLimit(auth *Auth) bool {
	cfg := loadLimitConfigFromAuth(auth)
	return cfg.MaxConcurrent != nil || cfg.MaxRPM != nil
}

func loadLimitConfigFromAuth(auth *Auth) LoadLimitConfig {
	if auth == nil {
		return LoadLimitConfig{}
	}
	if cfg, err := parseLoadLimitConfig(auth.Metadata[AttributeLoadLimit]); err == nil && (cfg.MaxConcurrent != nil || cfg.MaxRPM != nil) {
		return cfg
	}
	if raw := strings.TrimSpace(auth.Attributes[AttributeLoadLimit]); raw != "" {
		var parsed map[string]any
		if err := json.Unmarshal([]byte(raw), &parsed); err == nil {
			if cfg, errCfg := parseLoadLimitConfig(parsed); errCfg == nil {
				return cfg
			}
		}
	}
	return LoadLimitConfig{}
}

func parseLoadLimitConfig(value any) (LoadLimitConfig, error) {
	if value == nil {
		return LoadLimitConfig{}, nil
	}
	switch typed := value.(type) {
	case LoadLimitConfig:
		return validateParsedLoadLimitConfig(typed)
	case *LoadLimitConfig:
		if typed == nil {
			return LoadLimitConfig{}, nil
		}
		return validateParsedLoadLimitConfig(*typed)
	case map[string]any:
		return parseLoadLimitMap(typed)
	default:
		raw, errMarshal := json.Marshal(value)
		if errMarshal != nil {
			return LoadLimitConfig{}, fmt.Errorf("load_limit must be an object with max_concurrent or max_rpm")
		}
		var asMap map[string]any
		if errUnmarshal := json.Unmarshal(raw, &asMap); errUnmarshal != nil {
			return LoadLimitConfig{}, fmt.Errorf("load_limit must be an object with max_concurrent or max_rpm")
		}
		return parseLoadLimitMap(asMap)
	}
}

func parseLoadLimitMap(raw map[string]any) (LoadLimitConfig, error) {
	var cfg LoadLimitConfig
	for key, item := range raw {
		normalized := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(key), "_", "-"))
		switch normalized {
		case "max-concurrent":
			if item == nil {
				continue
			}
			v, ok := integerValue(item)
			if !ok || v < 0 {
				return LoadLimitConfig{}, fmt.Errorf("load_limit.max_concurrent must be a non-negative integer")
			}
			cfg.MaxConcurrent = &v
		case "max-rpm":
			if item == nil {
				continue
			}
			v, ok := integerValue(item)
			if !ok || v < 0 {
				return LoadLimitConfig{}, fmt.Errorf("load_limit.max_rpm must be a non-negative integer")
			}
			cfg.MaxRPM = &v
		default:
			return LoadLimitConfig{}, fmt.Errorf("load_limit contains unsupported field %q", key)
		}
	}
	return validateParsedLoadLimitConfig(cfg)
}

func validateParsedLoadLimitConfig(cfg LoadLimitConfig) (LoadLimitConfig, error) {
	if cfg.MaxConcurrent == nil && cfg.MaxRPM == nil {
		return LoadLimitConfig{}, fmt.Errorf("load_limit must contain max_concurrent or max_rpm")
	}
	if cfg.MaxConcurrent != nil && *cfg.MaxConcurrent < 0 {
		return LoadLimitConfig{}, fmt.Errorf("load_limit.max_concurrent must be a non-negative integer")
	}
	if cfg.MaxRPM != nil && *cfg.MaxRPM < 0 {
		return LoadLimitConfig{}, fmt.Errorf("load_limit.max_rpm must be a non-negative integer")
	}
	return cfg, nil
}

func integerValue(value any) (int, bool) {
	switch typed := value.(type) {
	case int:
		return typed, true
	case int64:
		return int(typed), true
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) || math.Trunc(typed) != typed || typed >= float64(math.MaxInt) || typed < float64(math.MinInt) {
			return 0, false
		}
		return int(typed), true
	case json.Number:
		parsed, err := typed.Int64()
		return int(parsed), err == nil
	case string:
		parsed, err := strconv.Atoi(strings.TrimSpace(typed))
		return parsed, err == nil
	default:
		return 0, false
	}
}

func stringValue(values map[string]any, key string) string {
	if values == nil {
		return ""
	}
	value, _ := values[key].(string)
	return strings.TrimSpace(value)
}

func (m *Manager) loadLimitSnapshot(auth *Auth) (loadLimitSettings, int, int, int, int, bool) {
	settings := m.loadLimitSettings(auth)
	count, self, _ := m.loadLimits.count(settings.poolKey, auth.ID)
	rpmTotal, rpmSelf, rpmExhausted := m.loadLimits.rpmCount(settings.rpmPoolKey, auth.ID, timeNow())
	return settings, count, self, rpmTotal, rpmSelf, rpmExhausted
}

func (m *Manager) loadLimitPoolLimit(settings loadLimitSettings, auth *Auth) int {
	if m == nil || settings.poolKey == "" {
		return settings.limit
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.loadLimitPoolLimitLocked(settings)
}

func (m *Manager) loadLimitPoolLimitLocked(settings loadLimitSettings) int {
	if m == nil || settings.poolKey == "" || strings.HasPrefix(settings.poolKey, "auth:") {
		return max(0, settings.limit)
	}
	// Home may dispatch credentials absent from m.auths. Use the selected
	// credential's own limit along with every locally known enabled member;
	// other nodes' pool members are not visible here.
	limit := settings.limit
	if limit < 0 {
		limit = 0
	}
	for _, member := range m.auths {
		if member == nil || isAuthDisabled(member) {
			continue
		}
		memberSettings := m.loadLimitSettingsLocked(member)
		if memberSettings.poolKey != settings.poolKey {
			continue
		}
		if memberSettings.limit > 0 && (limit == 0 || memberSettings.limit < limit) {
			limit = memberSettings.limit
		}
	}
	return limit
}

func (m *Manager) loadLimitRPMPoolLimit(settings loadLimitSettings) int {
	if m == nil || settings.rpmPoolKey == "" {
		return max(0, settings.rpmLimit)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.loadLimitRPMPoolLimitLocked(settings)
}

func (m *Manager) loadLimitRPMPoolLimitLocked(settings loadLimitSettings) int {
	if m == nil || settings.rpmPoolKey == "" || strings.HasPrefix(settings.rpmPoolKey, "auth:") {
		return max(0, settings.rpmLimit)
	}
	limit := max(0, settings.rpmLimit)
	for _, member := range m.auths {
		if member == nil || isAuthDisabled(member) {
			continue
		}
		memberSettings := m.loadLimitSettingsLocked(member)
		if memberSettings.rpmPoolKey != settings.rpmPoolKey {
			continue
		}
		if memberSettings.rpmLimit > 0 && (limit == 0 || memberSettings.rpmLimit < limit) {
			limit = memberSettings.rpmLimit
		}
	}
	return limit
}

func (m *Manager) loadLimitBlockedWithResetLocked(auth *Auth, now time.Time, checkRPM bool) (bool, time.Time) {
	if m == nil || auth == nil || m.loadLimits == nil {
		return false, time.Time{}
	}
	settings := m.loadLimitSettingsLocked(auth)
	count, self, _ := m.loadLimits.count(settings.poolKey, auth.ID)
	poolLimit := m.loadLimitPoolLimitLocked(settings)
	if (settings.limit > 0 && self >= settings.limit) || (poolLimit > 0 && count >= poolLimit) {
		return true, time.Time{}
	}
	if !checkRPM {
		return false, time.Time{}
	}
	rpmTotal, rpmSelf, rpmExhausted, poolReset, selfReset := m.loadLimits.rpmState(settings.rpmPoolKey, auth.ID, now)
	rpmPoolLimit := m.loadLimitRPMPoolLimitLocked(settings)
	return rpmBlockReset(rpmTotal, rpmSelf, rpmExhausted, poolReset, selfReset, settings.rpmLimit, rpmPoolLimit, settings.rpmConfigured)
}

func (m *Manager) loadLimitBlockedLocked(auth *Auth) bool {
	blocked, _ := m.loadLimitBlockedWithResetLocked(auth, timeNow(), true)
	return blocked
}

func (m *Manager) loadLimitBlocked(auth *Auth) bool {
	if m == nil || auth == nil || m.loadLimits == nil {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.loadLimitBlockedLocked(auth)
}

func (m *Manager) acquireLoadLimit(auth *Auth) (*loadLimitLease, bool) {
	if m == nil || auth == nil || m.loadLimits == nil {
		return nil, true
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if current := m.auths[auth.ID]; current != nil {
		auth = current
	}
	settings := m.loadLimitSettingsLocked(auth)
	poolLimit := m.loadLimitPoolLimitLocked(settings)
	return m.loadLimits.acquireConcurrency(auth.ID, settings.poolKey, settings.limit, poolLimit)
}

func (m *Manager) tryConsumeRPMLimit(auth *Auth) (bool, time.Time) {
	if m == nil || auth == nil || m.loadLimits == nil {
		return true, time.Time{}
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if current := m.auths[auth.ID]; current != nil {
		auth = current
	}
	settings := m.loadLimitSettingsLocked(auth)
	rpmPoolLimit := m.loadLimitRPMPoolLimitLocked(settings)
	return m.loadLimits.tryConsumeRPM(
		auth.ID,
		settings.rpmPoolKey,
		settings.rpmFixedMinute,
		settings.rpmLimit,
		rpmPoolLimit,
		settings.rpmConfigured,
		timeNow(),
	)
}

func (m *Manager) recordRPMSend(auth *Auth) {
	if m == nil || auth == nil || m.loadLimits == nil {
		return
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if current := m.auths[auth.ID]; current != nil {
		auth = current
	}
	settings := m.loadLimitSettingsLocked(auth)
	rpmPoolLimit := m.loadLimitRPMPoolLimitLocked(settings)
	m.loadLimits.recordRPMHit(
		auth.ID,
		settings.rpmPoolKey,
		settings.rpmFixedMinute,
		settings.rpmLimit,
		rpmPoolLimit,
		timeNow(),
	)
}

func parseOpenDesignRPMReset(resultErr *Error, now time.Time) (time.Time, bool) {
	if resultErr == nil || statusCodeFromResult(resultErr) != http.StatusTooManyRequests {
		return time.Time{}, false
	}
	raw := strings.TrimSpace(resultErr.Message)
	if raw == "" {
		return time.Time{}, false
	}
	code := strings.ToLower(strings.TrimSpace(ojson.Get(raw, "error.code").String()))
	limitKind := strings.ToLower(strings.TrimSpace(ojson.Get(raw, "error.details.limit_kind").String()))
	msg := strings.ToLower(strings.TrimSpace(ojson.Get(raw, "error.message").String()))
	if code != "tier_limit_exceeded" || (limitKind != "rpm" && !strings.Contains(msg, "rpm limit exceeded")) {
		return time.Time{}, false
	}
	if rawResetAt := strings.TrimSpace(ojson.Get(raw, "error.details.reset_at").String()); rawResetAt != "" {
		if resetAt, errParse := time.Parse(time.RFC3339, rawResetAt); errParse == nil && resetAt.After(now) {
			return resetAt, true
		}
	}
	if sec := ojson.Get(raw, "error.details.reset_after_sec").Int(); sec > 0 {
		return now.Add(time.Duration(sec) * time.Second), true
	}
	return now.UTC().Truncate(time.Minute).Add(time.Minute), true
}

func (m *Manager) recordUpstreamRPMExhaustion(auth *Auth, result Result, now time.Time) {
	if m == nil || m.loadLimits == nil || auth == nil || result.Success || result.Error == nil {
		return
	}
	if !strings.EqualFold(strings.TrimSpace(auth.Provider), "opendesign") {
		return
	}
	resetAt, ok := parseOpenDesignRPMReset(result.Error, now)
	if !ok || !resetAt.After(now) {
		return
	}
	settings := m.loadLimitSettings(auth)
	m.loadLimits.markRPMExhausted(settings.rpmPoolKey, settings.rpmFixedMinute, resetAt)
}

func (m *Manager) loadLimitSignal() <-chan struct{} {
	m.loadLimits.mu.Lock()
	defer m.loadLimits.mu.Unlock()
	return m.loadLimits.notify
}

func (m *Manager) notifyLoadLimitChange() {
	if m == nil || m.loadLimits == nil {
		return
	}
	m.loadLimits.mu.Lock()
	close(m.loadLimits.notify)
	m.loadLimits.notify = make(chan struct{})
	m.loadLimits.mu.Unlock()
}

type loadLimitDeadlineKey struct{}

// withLoadLimitDeadline fixes the load-limit wait budget for one retry round.
// Selection and slot acquisition are separate steps, so a request that loses a
// slot race reselects; carrying the deadline keeps that from restarting the wait.
func (m *Manager) withLoadLimitDeadline(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Value(loadLimitDeadlineKey{}).(time.Time); ok {
		return ctx
	}
	_, _, maxWait := m.retrySettings()
	return context.WithValue(ctx, loadLimitDeadlineKey{}, timeNow().Add(maxWait))
}

// loadLimitWaitBudget returns the remaining load-limit wait for ctx.
func (m *Manager) loadLimitWaitBudget(ctx context.Context) time.Duration {
	if ctx != nil {
		if deadline, ok := ctx.Value(loadLimitDeadlineKey{}).(time.Time); ok {
			return deadline.Sub(timeNow())
		}
	}
	_, _, maxWait := m.retrySettings()
	return maxWait
}

func (m *Manager) waitForLoadLimit(ctx context.Context, maxWait int64, signals ...<-chan struct{}) error {
	return m.waitForLoadLimitUntil(ctx, maxWait, time.Time{}, signals...)
}

func (m *Manager) waitForLoadLimitUntil(ctx context.Context, maxWait int64, resetAt time.Time, signals ...<-chan struct{}) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if maxWait <= 0 {
		return &Error{Code: ErrorCodeLoadLimit, Message: "all credentials are at their load limit", Retryable: true, HTTPStatus: 429}
	}
	deadline := timeNow().Add(time.Duration(maxWait))
	for {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		now := timeNow()
		// If the RPM window that caused saturation already rolled over before
		// entering the wait, reselect immediately instead of sleeping out the budget.
		if !resetAt.IsZero() && !resetAt.After(now) {
			return nil
		}
		notify := m.loadLimitSignal()
		if len(signals) > 0 {
			notify = signals[0]
		}
		if notify == nil {
			return nil
		}
		remaining := deadline.Sub(now)
		if remaining <= 0 {
			return &Error{Code: ErrorCodeLoadLimit, Message: "all credentials are at their load limit", Retryable: true, HTTPStatus: 429}
		}
		waitFor := remaining
		wakeEarly := false
		if !resetAt.IsZero() && resetAt.After(now) {
			if untilReset := resetAt.Sub(now); untilReset < waitFor {
				waitFor = untilReset
				wakeEarly = true
			}
		}
		if m != nil && m.loadLimits != nil {
			if wakeAt := m.loadLimits.nextRPMWake(now); !wakeAt.IsZero() && wakeAt.After(now) {
				if untilWake := wakeAt.Sub(now); untilWake < waitFor {
					waitFor = untilWake
					wakeEarly = true
				}
			}
		}
		timer := time.NewTimer(waitFor)
		select {
		case <-notify:
			timer.Stop()
			return nil
		case <-timer.C:
			if wakeEarly {
				return nil
			}
			return &Error{Code: ErrorCodeLoadLimit, Message: "all credentials are at their load limit", Retryable: true, HTTPStatus: 429}
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

var timeNow = func() time.Time { return time.Now() }

func loadLimitSource(configured, defaulted bool) string {
	if configured {
		return "explicit"
	}
	if defaulted {
		return "default"
	}
	return "unlimited"
}

func (m *Manager) LoadLimitStatus(authID string) (LoadLimitStatus, bool) {
	if m == nil {
		return LoadLimitStatus{}, false
	}
	auth, ok := m.GetByID(authID)
	if !ok || auth == nil {
		return LoadLimitStatus{}, false
	}
	settings, count, self, rpmTotal, rpmSelf, rpmExhausted := m.loadLimitSnapshot(auth)
	rpmEffective := m.loadLimitRPMPoolLimit(settings)
	if rpmExhausted && rpmEffective > 0 && rpmTotal < rpmEffective {
		rpmTotal = rpmEffective
	}
	return LoadLimitStatus{
		InFlight:          count,
		InFlightSelf:      self,
		EffectiveLimit:    m.loadLimitPoolLimit(settings, auth),
		MemberLimit:       settings.limit,
		Explicit:          settings.configured,
		Default:           settings.defaulted,
		Source:            loadLimitSource(settings.configured, settings.defaulted),
		Pool:              publicLoadPool(settings.poolKey),
		RPMUsed:           rpmTotal,
		RPMUsedSelf:       rpmSelf,
		RPMEffectiveLimit: rpmEffective,
		RPMMemberLimit:    settings.rpmLimit,
		RPMExplicit:       settings.rpmConfigured,
		RPMDefault:        settings.rpmDefaulted,
		RPMSource:         loadLimitSource(settings.rpmConfigured, settings.rpmDefaulted),
		RPMPool:           publicLoadPool(settings.rpmPoolKey),
	}, true
}

func ApplyLoadLimitMetadata(auth *Auth) {
	if auth == nil {
		return
	}
	if auth.Attributes == nil {
		auth.Attributes = make(map[string]string)
	}
	delete(auth.Attributes, AttributeLoadLimit)
	delete(auth.Attributes, AttributeLoadPool)
	if cfg, err := parseLoadLimitConfig(auth.Metadata[AttributeLoadLimit]); err == nil && (cfg.MaxConcurrent != nil || cfg.MaxRPM != nil) {
		raw, _ := json.Marshal(cfg)
		auth.Attributes[AttributeLoadLimit] = string(raw)
	}
	if pool := stringValue(auth.Metadata, AttributeLoadPool); pool != "" {
		auth.Attributes[AttributeLoadPool] = pool
	}
}

func ValidateLoadLimit(value any) error {
	if value == nil {
		return nil
	}
	_, err := parseLoadLimitConfig(value)
	return err
}
