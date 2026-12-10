package auth

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/json"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

const (
	AttributeLoadLimit = "load_limit"
	AttributeLoadPool  = "load_pool"
	ErrorCodeLoadLimit = "load_limit"
)

// LoadLimitConfig is the provider-neutral concurrency setting. A non-positive
// value means unlimited. The pointer preserves the difference between an
// explicit setting and an omitted setting so provider defaults can apply.
type LoadLimitConfig struct {
	MaxConcurrent *int `yaml:"max-concurrent,omitempty" json:"max-concurrent,omitempty"`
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
	limit      int
	configured bool
	defaulted  bool
	poolKey    string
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

type loadLimitTracker struct {
	mu     sync.Mutex
	pools  map[string]*loadLimitPool
	notify chan struct{}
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
	InFlight       int    `json:"load_in_flight"`
	InFlightSelf   int    `json:"load_in_flight_self"`
	EffectiveLimit int    `json:"load_limit"`
	Explicit       bool   `json:"load_limit_explicit"`
	Default        bool   `json:"load_limit_default"`
	MemberLimit    int    `json:"-"`
	Source         string `json:"load_limit_source"`
	Pool           string `json:"load_pool"`
}

func newLoadLimitTracker() *loadLimitTracker {
	return &loadLimitTracker{pools: make(map[string]*loadLimitPool), notify: make(chan struct{})}
}

func (t *loadLimitTracker) poolLocked(key string) *loadLimitPool {
	p := t.pools[key]
	if p == nil {
		p = &loadLimitPool{member: make(map[string]int)}
		t.pools[key] = p
	}
	return p
}

func (t *loadLimitTracker) acquire(authID, poolKey string, memberLimit, poolLimit int, members bool) (*loadLimitLease, bool) {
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
	if !members {
		return nil, false
	}
	p.count++
	p.member[authID]++
	return &loadLimitLease{tracker: t, poolKey: poolKey, authID: authID}, true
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

func (m *Manager) loadLimitSettings(auth *Auth) loadLimitSettings {
	if auth == nil {
		return loadLimitSettings{}
	}
	limit, explicit := loadLimitValue(auth)
	defaulted := false
	if !explicit && strings.EqualFold(strings.TrimSpace(auth.Provider), "opendesign") {
		tier := strings.ToLower(strings.TrimSpace(stringValue(auth.Metadata, "tier")))
		if tier == "" {
			tier = strings.ToLower(strings.TrimSpace(auth.Attributes["tier"]))
		}
		if value, ok := opendesignLoadDefaults[tier]; ok {
			limit, explicit, defaulted = value, false, true
		}
	}
	poolKey := stringValue(auth.Metadata, AttributeLoadPool)
	if poolKey == "" {
		poolKey = strings.TrimSpace(auth.Attributes[AttributeLoadPool])
	}
	if strings.EqualFold(strings.TrimSpace(auth.Provider), "opendesign") {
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
	return loadLimitSettings{limit: limit, configured: explicit, defaulted: defaulted, poolKey: poolKey}
}

// Provider defaults live in one table so adding another provider does not
// change the generic gate.
var opendesignLoadDefaults = map[string]int{"go": 10, "plus": 20, "pro": 30, "max": 50}

func loadLimitValue(auth *Auth) (int, bool) {
	if auth == nil {
		return 0, false
	}
	if value, ok := loadLimitFromAny(auth.Metadata[AttributeLoadLimit]); ok {
		return value, true
	}
	if raw := strings.TrimSpace(auth.Attributes[AttributeLoadLimit]); raw != "" {
		var config LoadLimitConfig
		if err := json.Unmarshal([]byte(raw), &config); err == nil && config.MaxConcurrent != nil {
			return *config.MaxConcurrent, true
		}
	}
	return 0, false
}

func loadLimitFromAny(value any) (int, bool) {
	if value == nil {
		return 0, false
	}
	if config, ok := value.(map[string]any); ok {
		for key, item := range config {
			if strings.EqualFold(strings.ReplaceAll(key, "_", "-"), "max-concurrent") {
				return integerValue(item)
			}
		}
		return 0, true
	}
	var config LoadLimitConfig
	raw, errMarshal := json.Marshal(value)
	if errMarshal == nil && json.Unmarshal(raw, &config) == nil && config.MaxConcurrent != nil {
		return *config.MaxConcurrent, true
	}
	return 0, false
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

func (m *Manager) loadLimitSnapshot(auth *Auth) (loadLimitSettings, int, int) {
	settings := m.loadLimitSettings(auth)
	count, self, _ := m.loadLimits.count(settings.poolKey, auth.ID)
	return settings, count, self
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
		memberSettings := m.loadLimitSettings(member)
		if memberSettings.poolKey != settings.poolKey {
			continue
		}
		if memberSettings.limit > 0 && (limit == 0 || memberSettings.limit < limit) {
			limit = memberSettings.limit
		}
	}
	return limit
}

func (m *Manager) loadLimitBlockedLocked(auth *Auth) bool {
	if m == nil || auth == nil || m.loadLimits == nil {
		return false
	}
	settings := m.loadLimitSettings(auth)
	count, self, _ := m.loadLimits.count(settings.poolKey, auth.ID)
	poolLimit := m.loadLimitPoolLimitLocked(settings)
	return (settings.limit > 0 && self >= settings.limit) || (poolLimit > 0 && count >= poolLimit)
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
	settings := m.loadLimitSettings(auth)
	poolLimit := m.loadLimitPoolLimitLocked(settings)
	return m.loadLimits.acquire(auth.ID, settings.poolKey, settings.limit, poolLimit, true)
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
		notify := m.loadLimitSignal()
		if len(signals) > 0 {
			notify = signals[0]
		}
		if notify == nil {
			return nil
		}
		remaining := deadline.Sub(timeNow())
		if remaining <= 0 {
			return &Error{Code: ErrorCodeLoadLimit, Message: "all credentials are at their load limit", Retryable: true, HTTPStatus: 429}
		}
		timer := time.NewTimer(remaining)
		select {
		case <-notify:
			timer.Stop()
			return nil
		case <-timer.C:
			return &Error{Code: ErrorCodeLoadLimit, Message: "all credentials are at their load limit", Retryable: true, HTTPStatus: 429}
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

var timeNow = func() time.Time { return time.Now() }

func (m *Manager) LoadLimitStatus(authID string) (LoadLimitStatus, bool) {
	if m == nil {
		return LoadLimitStatus{}, false
	}
	auth, ok := m.GetByID(authID)
	if !ok || auth == nil {
		return LoadLimitStatus{}, false
	}
	settings, count, self := m.loadLimitSnapshot(auth)
	source := "unlimited"
	if settings.configured {
		source = "explicit"
	} else if settings.defaulted {
		source = "default"
	}
	return LoadLimitStatus{InFlight: count, InFlightSelf: self, EffectiveLimit: m.loadLimitPoolLimit(settings, auth), MemberLimit: settings.limit, Explicit: settings.configured, Default: settings.defaulted, Source: source, Pool: publicLoadPool(settings.poolKey)}, true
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
	if value, ok := loadLimitFromAny(auth.Metadata[AttributeLoadLimit]); ok {
		raw, _ := json.Marshal(LoadLimitConfig{MaxConcurrent: &value})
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
	_, ok := loadLimitFromAny(value)
	if !ok {
		return fmt.Errorf("load_limit must contain max_concurrent")
	}
	return nil
}
