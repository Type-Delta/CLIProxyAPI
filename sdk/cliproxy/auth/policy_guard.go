package auth

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

const (
	policyReplayTTL      = time.Minute
	policySessionLimit   = 4096
	policyStreamMaxBytes = 256 << 10
)

// PolicyGuard holds local OAuth refusal state for the lifetime of a session.
type PolicyGuard struct {
	mu        sync.Mutex
	sessions  map[policySessionKey]*policySession
	now       func() time.Time
	nextSweep time.Time
}

type policySessionKey struct {
	provider string
	session  string
	caller   string
}

type policyRequestKey struct {
	model   string
	payload [sha256.Size]byte
}

type policySession struct {
	authID     string
	category   string
	expires    time.Time
	lastUsed   time.Time
	quarantine bool
	refusals   map[policyRequestKey]policyRefusal
}

type policyRefusal struct {
	at  time.Time
	err error
}

// policyStreamReplay is a stop error within routing. The streaming entrypoint
// converts it back to the native frames after dispatch has been stopped.
type policyStreamReplay struct {
	error
	frames [][]byte
}

func (e *policyStreamReplay) Unwrap() error { return e.error }

func replayPolicyStream(err error) *cliproxyexecutor.StreamResult {
	var replay *policyStreamReplay
	if !errors.As(err, &replay) {
		return nil
	}
	chunks := make(chan cliproxyexecutor.StreamChunk, len(replay.frames))
	for _, frame := range replay.frames {
		chunks <- cliproxyexecutor.StreamChunk{Payload: slices.Clone(frame)}
	}
	close(chunks)
	return &cliproxyexecutor.StreamResult{Headers: http.Header{"Content-Type": {"text/event-stream"}}, Chunks: chunks}
}

type policyGuardRequest struct {
	session      string
	caller       string
	request      policyRequestKey
	ttl          time.Duration
	threshold    int
	providers    []string
	global       bool
	claude       bool
	ag           bool
	stream       bool
	nativeClaude bool
	callerPinned bool
}

func (r policyGuardRequest) enabled(provider string) bool {
	return r.global || (provider == "claude" && r.claude) || (provider == "antigravity" && r.ag)
}

type policyGuardContextKey struct{}

func (m *Manager) withPolicyGuard(ctx context.Context, providers []string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, stream bool) context.Context {
	cfg := m.runtimeConfigSnapshot()
	requiredKind, _ := ctx.Value(requiredAuthKindContextKey{}).(string)
	if requiredKind == AuthKindAPIKey || cfg == nil || isCountTokensOperationMetadata(opts.Metadata) {
		return ctx
	}
	settings := cfg.Routing.OAuthSafeguard.PolicyGuard
	if !settings.Enabled && !cfg.ClaudeHeaderDefaults.OAuthSafeguard && !cfg.Antigravity.OAuthSafeguard {
		return ctx
	}
	payload := opts.OriginalRequest
	if len(payload) == 0 {
		payload = req.Payload
	}
	session, _ := extractExplicitSessionIDs(opts.Headers, payload, nil)
	if session == "" {
		// Execution session IDs are explicit even when the HTTP request carries
		// no session header, for example on a Responses WebSocket connection.
		session, _ = extractExplicitSessionIDs(opts.Headers, payload, cloneRequestMetadata(opts.Metadata))
	}
	if session == "" {
		return ctx
	}
	ttl, err := time.ParseDuration(settings.SessionTTL)
	if err != nil || ttl <= 0 {
		ttl = time.Hour
	}
	threshold := settings.FallbackThreshold
	if threshold <= 0 {
		threshold = 3
	}
	return context.WithValue(ctx, policyGuardContextKey{}, policyGuardRequest{
		session: session, caller: sessionMetadataString(opts.Metadata, cliproxyexecutor.CallerScopeMetadataKey),
		request: policyRequestKey{model: req.Model, payload: sha256.Sum256(payload)},
		ttl:     ttl, threshold: threshold, providers: providers,
		global: settings.Enabled, claude: cfg.ClaudeHeaderDefaults.OAuthSafeguard, ag: cfg.Antigravity.OAuthSafeguard,
		stream:       stream,
		nativeClaude: cliproxyexecutor.ResponseFormatOrSource(opts).String() == "claude",
		callerPinned: pinnedAuthIDFromMetadata(opts.Metadata) != "",
	})
}

func (r policyGuardRequest) key(provider string) policySessionKey {
	provider = canonicalSchedulingProvider(provider)
	return policySessionKey{provider: provider, session: r.session, caller: r.caller}
}

func (g *PolicyGuard) clock() time.Time {
	if g.now != nil {
		return g.now()
	}
	return time.Now()
}

func (g *PolicyGuard) sessionAt(key policySessionKey, now time.Time) *policySession {
	if !now.Before(g.nextSweep) {
		for key, session := range g.sessions {
			if !now.Before(session.expires) {
				delete(g.sessions, key)
			} else {
				session.pruneReplay(now)
			}
		}
		g.nextSweep = now.Add(time.Minute)
	}
	session := g.sessions[key]
	if session != nil && !now.Before(session.expires) {
		delete(g.sessions, key)
		return nil
	}
	return session
}

func (s *policySession) pruneReplay(now time.Time) {
	for key, replay := range s.refusals {
		if replay.err != nil && now.Sub(replay.at) >= policyReplayTTL {
			replay.err = nil
			s.refusals[key] = replay
		}
	}
}

func (g *PolicyGuard) observe(r policyGuardRequest, provider, authID string, block clienterror.PolicyBlock, refusal error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.clock()
	key := r.key(provider)
	session := g.sessionAt(key, now)
	if session == nil {
		if g.sessions == nil {
			g.sessions = make(map[policySessionKey]*policySession)
		}
		if len(g.sessions) >= policySessionLimit {
			var oldestKey policySessionKey
			var oldest *policySession
			for candidateKey, candidate := range g.sessions {
				if !now.Before(candidate.expires) {
					delete(g.sessions, candidateKey)
					continue
				}
				if oldest == nil || candidate.lastUsed.Before(oldest.lastUsed) {
					oldestKey, oldest = candidateKey, candidate
				}
			}
			if len(g.sessions) >= policySessionLimit {
				delete(g.sessions, oldestKey)
			}
		}
		session = &policySession{authID: authID, refusals: make(map[policyRequestKey]policyRefusal)}
		g.sessions[key] = session
	}
	session.lastUsed = now
	session.expires = now.Add(r.ttl)
	session.pruneReplay(now)
	if session.quarantine {
		return
	}
	if prior, duplicate := session.refusals[r.request]; !duplicate || now.Sub(prior.at) >= policyReplayTTL {
		session.refusals[r.request] = policyRefusal{at: now, err: refusal}
	}
	session.category = block.Category
	session.quarantine = block.Severity == clienterror.Hard || len(session.refusals) >= r.threshold
	if session.quarantine {
		session.refusals = nil
	}
}

func (g *PolicyGuard) check(r policyGuardRequest, providers []string) (authID, provider string, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.clock()
	for _, provider := range providers {
		key := r.key(provider)
		if !r.enabled(key.provider) {
			continue
		}
		session := g.sessionAt(key, now)
		if session == nil {
			continue
		}
		session.lastUsed = now
		session.expires = now.Add(r.ttl)
		session.pruneReplay(now)
		if session.quarantine {
			return "", provider, policyGuardError(key.provider, session.category, "Use a new session for an allowed request.")
		}
		if replay := session.refusals[r.request]; replay.err != nil {
			errReplay := replay.err
			if streamReplay, ok := errReplay.(*policyStreamReplay); ok && (!r.stream || !r.nativeClaude) {
				errReplay = streamReplay.error
			}
			return "", provider, wrapRequestStopError(errReplay)
		}
		return session.authID, provider, nil
	}
	return "", "", nil
}

func policyGuardError(provider, category, next string) error {
	names := map[string]string{"claude": "Claude", "codex": "Codex", "openai": "OpenAI", "gemini": "Gemini", "antigravity": "Antigravity", "devin": "Devin"}
	name := names[provider]
	if name == "" {
		name = provider
	}
	return wrapRequestStopError(&Error{
		HTTPStatus: http.StatusBadRequest,
		Message:    fmt.Sprintf("%s OAuth safeguard blocked this session (%s). %s", name, category, next),
	})
}

func (m *Manager) applyPolicyGuardPin(ctx context.Context, providers []string, opts cliproxyexecutor.Options) (context.Context, []string, cliproxyexecutor.Options, error) {
	r, ok := ctx.Value(policyGuardContextKey{}).(policyGuardRequest)
	kind, _ := ctx.Value(requiredAuthKindContextKey{}).(string)
	if !ok || kind == AuthKindAPIKey || m.HomeEnabled() || isCountTokensOperationMetadata(opts.Metadata) {
		return ctx, providers, opts, nil
	}
	pin := pinnedAuthIDFromMetadata(opts.Metadata)
	if pin != "" {
		if auth, found := m.GetByID(pin); found {
			if auth.AuthKind() != AuthKindOAuth {
				return ctx, providers, opts, nil
			}
			provider := canonicalSchedulingProvider(executorKeyFromAuth(auth))
			if slices.Contains(providers, provider) {
				return ctx, providers, opts, m.checkPolicyGuardDispatch(ctx, provider, auth)
			}
			return ctx, providers, opts, nil
		}
	}
	authID, provider, err := m.policyGuard.check(r, providers)
	if err != nil {
		if pin == "" && kind == "" {
			keyCtx := withRequiredAuthKind(ctx, AuthKindAPIKey)
			if m.HasAlternativeTargetForModel(keyCtx, providers, r.request.model, opts, "") {
				return keyCtx, providers, opts, nil
			}
		}
		return ctx, providers, opts, err
	}
	if authID == "" {
		return ctx, providers, opts, nil
	}
	if pin != "" && pin != authID {
		return ctx, providers, opts, policyGuardError(r.key(provider).provider, "credential_binding", "Continue using the original credential.")
	}
	opts.Metadata = cloneRequestMetadata(opts.Metadata)
	opts.EnsureMetadata()
	opts.Metadata[cliproxyexecutor.PinnedAuthMetadataKey] = authID
	return ctx, []string{provider}, opts, nil
}

func (m *Manager) observePolicyGuard(ctx context.Context, auth *Auth, provider string, refusal error, frames ...[]byte) bool {
	if ctx == nil || refusal == nil || auth == nil || auth.AuthKind() != AuthKindOAuth {
		return false
	}
	r, ok := ctx.Value(policyGuardContextKey{}).(policyGuardRequest)
	if !ok || !r.enabled(canonicalSchedulingProvider(provider)) {
		return false
	}
	status := statusCodeFromError(refusal)
	block, classified := clienterror.ClassifyPolicyBlock(status, refusal)
	if !classified {
		return false
	}
	// Keep the public error payload without retaining attempt state or headers.
	replay := &Error{HTTPStatus: http.StatusBadRequest, Message: refusal.Error()}
	if original, ok := refusal.(*Error); ok {
		replay.Code, replay.Message = original.Code, original.Message
	}
	var payload error = replay
	if r.nativeClaude && block.Severity == clienterror.FallbackEligible && len(frames) != 0 {
		payload = &policyStreamReplay{error: replay, frames: frames}
	}
	m.policyGuard.observe(r, provider, auth.ID, block, payload)
	return true
}

type policyGuardDispatchError struct {
	err                 error
	allowAPIKeyFallback bool
}

func (e *policyGuardDispatchError) Error() string { return e.err.Error() }
func (e *policyGuardDispatchError) Unwrap() error { return e.err }

func withoutPinnedAuthMetadata(metadata map[string]any) map[string]any {
	if len(metadata) == 0 {
		return metadata
	}
	if _, hasPin := metadata[cliproxyexecutor.PinnedAuthMetadataKey]; !hasPin {
		return metadata
	}
	cloned := cloneRequestMetadata(metadata)
	delete(cloned, cliproxyexecutor.PinnedAuthMetadataKey)
	return cloned
}

// policyGuardAPIKeyFallback switches an unpinned mixed-pool request to API-key
// selection when a late OAuth quarantine or replay blocks dispatch.
func (m *Manager) policyGuardAPIKeyFallback(ctx context.Context, model string, opts cliproxyexecutor.Options, err error) (context.Context, []string, bool) {
	var dispatchErr *policyGuardDispatchError
	if !errors.As(err, &dispatchErr) || !dispatchErr.allowAPIKeyFallback {
		return ctx, nil, false
	}
	r, ok := ctx.Value(policyGuardContextKey{}).(policyGuardRequest)
	if !ok || r.callerPinned {
		return ctx, nil, false
	}
	if kind, _ := ctx.Value(requiredAuthKindContextKey{}).(string); kind != "" {
		return ctx, nil, false
	}
	if m.HomeEnabled() {
		return ctx, r.providers, true
	}
	keyCtx := withRequiredAuthKind(ctx, AuthKindAPIKey)
	checkOpts := opts
	checkOpts.Metadata = withoutPinnedAuthMetadata(opts.Metadata)
	if !m.HasAlternativeTargetForModel(keyCtx, r.providers, model, checkOpts, "") {
		return ctx, nil, false
	}
	return keyCtx, r.providers, true
}

// checkPolicyGuardDispatch also protects against a concurrent refusal between
// credential selection and dispatch, and checks a credential supplied by Home.
func (m *Manager) checkPolicyGuardDispatch(ctx context.Context, provider string, auth *Auth) error {
	r, ok := ctx.Value(policyGuardContextKey{}).(policyGuardRequest)
	if !ok || auth == nil || auth.AuthKind() != AuthKindOAuth {
		return nil
	}
	pinned, _, err := m.policyGuard.check(r, []string{provider})
	if err != nil {
		return &policyGuardDispatchError{err: err, allowAPIKeyFallback: true}
	}
	if pinned != "" && pinned != auth.ID {
		return &policyGuardDispatchError{
			err:                 policyGuardError(strings.ToLower(provider), "credential_binding", "Continue using the original credential."),
			allowAPIKeyFallback: false,
		}
	}
	return nil
}
