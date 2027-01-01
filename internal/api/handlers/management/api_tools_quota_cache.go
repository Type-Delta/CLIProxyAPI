package management

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"maps"
	"math"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/json"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

const (
	quotaResultCacheTTL = 3 * time.Minute
	// Claude quota reads (usage, profile, reset grants) share Anthropic's
	// tight OAuth rate limit, so their successful results live longer.
	claudeQuotaResultCacheTTL = 10 * time.Minute
	quota429FallbackTTL       = 3 * time.Minute
)

type quotaRequestKind uint8

const (
	quotaRequestNotCacheable quotaRequestKind = iota
	quotaRequestCacheable
	quotaRequestCodexConsume
	quotaRequestClaudeReset
)

// quotaCacheKey contains only digests. Raw credentials, headers, and proxy
// URLs never become map keys.
type quotaCacheKey struct {
	requestHash string
	baseHash    string
	authHash    string
	backoffHash string
	// resultTTL is how long a successful result stays cached.
	resultTTL time.Duration
}

type quotaCallOutcome struct {
	response           apiCallResponse
	cachedAt           time.Time
	hasResponse        bool
	outerStatus        int
	outerError         string
	rateLimited        bool
	retryAfter         time.Duration
	retryAfterProvided bool
	uncacheable        bool
	callerCanceled     bool
	fromCache          bool
	claudeResetGrants  *claudeResetGrantCatalog
}

func (o quotaCallOutcome) clone() quotaCallOutcome {
	copyOutcome := o
	copyOutcome.response.Header = cloneResponseHeader(o.response.Header)
	return copyOutcome
}

func (o quotaCallOutcome) successfulResponse() bool {
	return o.hasResponse && o.response.StatusCode >= http.StatusOK && o.response.StatusCode < http.StatusMultipleChoices
}

type quotaCacheEntry struct {
	baseHash  string
	authHash  string
	expiresAt time.Time
	outcome   quotaCallOutcome
}

type quotaFlight struct {
	baseHash    string
	authHash    string
	done        chan struct{}
	outcome     quotaCallOutcome
	expiresAt   time.Time
	invalidated bool
}

type quotaBackoff struct {
	requestHash string
	authHash    string
	expiresAt   time.Time
	outcome     quotaCallOutcome
}

// apiCallQuotaCache deduplicates the provider-facing requests made by the
// management quota page. It is owned by one Handler and is safe for concurrent
// requests from multiple management clients.
type apiCallQuotaCache struct {
	mu                  sync.Mutex
	now                 func() time.Time
	entries             map[string]quotaCacheEntry
	flights             map[string]*quotaFlight
	backoffs            map[string]quotaBackoff
	claudeResetRequests map[string]time.Time
}

func newAPICallQuotaCache(now func() time.Time) *apiCallQuotaCache {
	if now == nil {
		now = time.Now
	}
	return &apiCallQuotaCache{
		now:      now,
		entries:  make(map[string]quotaCacheEntry),
		flights:  make(map[string]*quotaFlight),
		backoffs: make(map[string]quotaBackoff),
	}
}

func (q *apiCallQuotaCache) currentTime() time.Time {
	if q == nil || q.now == nil {
		return time.Now()
	}
	return q.now()
}

// do returns a cached result, waits for an existing request, or runs fn as
// the single leader. The leader uses a context without the caller's
// cancellation so a disconnected caller cannot strand the shared flight or
// prevent a successful result from being cached for other clients.
func (q *apiCallQuotaCache) do(ctx context.Context, key quotaCacheKey, fn func(context.Context) quotaCallOutcome) quotaCallOutcome {
	return q.doWithMode(ctx, key, fn, false)
}

// doBackground reuses a recent base usage response across header variants and
// allows its own leader request to stop when the collector is canceled.
func (q *apiCallQuotaCache) doBackground(ctx context.Context, key quotaCacheKey, fn func(context.Context) quotaCallOutcome) quotaCallOutcome {
	return q.doWithMode(ctx, key, fn, true)
}

func (q *apiCallQuotaCache) doWithMode(ctx context.Context, key quotaCacheKey, fn func(context.Context) quotaCallOutcome, background bool) quotaCallOutcome {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return quotaCallOutcome{
			outerStatus: http.StatusBadGateway,
			outerError:  "request failed",
		}
	}
	if q == nil || key.requestHash == "" {
		if errContext := ctx.Err(); errContext != nil {
			return quotaCallOutcome{callerCanceled: true}
		}
		return fn(ctx)
	}
	if errContext := ctx.Err(); errContext != nil {
		return quotaCallOutcome{callerCanceled: true}
	}

	q.mu.Lock()
	q.ensureMapsLocked()
	now := q.currentTime()
	q.purgeExpiredLocked(now)

	if backoff, ok := q.backoffs[key.backoffHash]; ok && now.Before(backoff.expiresAt) {
		outcome := backoff.outcome.clone()
		if strings.HasPrefix(key.requestHash, sharedClaudeUsageKeyPrefix) && key.requestHash != backoff.requestHash {
			outcome.response.Header = claudeUsageCacheHeaders(outcome.response.Header)
			outcome.response.Body = "{}"
		}
		q.mu.Unlock()
		return q.replayOutcome(outcome, backoff.expiresAt, now)
	}

	if background && key.baseHash != "" {
		var latest quotaCacheEntry
		found := false
		for _, entry := range q.entries {
			if entry.baseHash == key.baseHash && entry.outcome.successfulResponse() && now.Before(entry.expiresAt) && (!found || entry.outcome.cachedAt.After(latest.outcome.cachedAt)) {
				latest = entry
				found = true
			}
		}
		if found {
			outcome := latest.outcome.clone()
			q.mu.Unlock()
			return q.replayOutcome(outcome, latest.expiresAt, now)
		}
		for _, flight := range q.flights {
			if flight.baseHash == key.baseHash {
				q.mu.Unlock()
				select {
				case <-flight.done:
					return q.replayOutcome(flight.outcome.clone(), flight.expiresAt, q.currentTime())
				case <-ctx.Done():
					return quotaCallOutcome{callerCanceled: true}
				}
			}
		}
	}
	entry, found := q.entries[key.requestHash]
	if isSharedClaudeUsageRequest(key.requestHash) {
		// A reset reconciliation leads its own observation. Its successful
		// response may satisfy subsequent reads for the same credential.
		if reset, ok := q.entries[key.requestHash+claudeResetReconcileSuffix]; ok && reset.outcome.successfulResponse() &&
			(!found || reset.outcome.cachedAt.After(entry.outcome.cachedAt)) {
			entry, found = reset, true
		}
	}
	if found && now.Before(entry.expiresAt) {
		outcome := entry.outcome.clone()
		q.mu.Unlock()
		return q.replayOutcome(outcome, entry.expiresAt, now)
	}
	if flight, ok := q.flights[key.requestHash]; ok {
		q.mu.Unlock()
		select {
		case <-flight.done:
			return q.replayOutcome(flight.outcome.clone(), flight.expiresAt, q.currentTime())
		case <-ctx.Done():
			return quotaCallOutcome{callerCanceled: true}
		}
	}

	flight := &quotaFlight{
		baseHash: key.baseHash,
		authHash: key.authHash,
		done:     make(chan struct{}),
	}
	q.flights[key.requestHash] = flight
	q.mu.Unlock()

	// Keep the provider operation alive after the leader's HTTP request is
	// canceled. The existing HTTP client behavior still governs its timeout.
	leaderCtx := context.WithoutCancel(ctx)
	if background {
		leaderCtx = ctx
	}
	outcome := quotaCallOutcome{}
	func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				log.WithField("panic", recovered).Error("management quota request panicked")
				outcome = quotaCallOutcome{
					outerStatus: http.StatusBadGateway,
					outerError:  "request failed",
					uncacheable: true,
				}
			}
		}()
		outcome = fn(leaderCtx)
	}()

	if background && ctx.Err() != nil {
		outcome.callerCanceled = true
	}
	now = q.currentTime()
	outcome.cachedAt = now
	q.mu.Lock()
	if currentFlight, ok := q.flights[key.requestHash]; ok && currentFlight == flight {
		delete(q.flights, key.requestHash)
	}
	rateLimited := outcome.rateLimited || (outcome.hasResponse && outcome.response.StatusCode == http.StatusTooManyRequests)
	var retryTTL time.Duration
	if rateLimited {
		retryTTL, _ = q.retryAfterForOutcome(outcome, now)
		flight.expiresAt = now.Add(retryTTL)
	}
	if !flight.invalidated && !outcome.uncacheable && !outcome.callerCanceled {
		ttl := key.resultTTL
		if ttl <= 0 {
			ttl = quotaResultCacheTTL
		}
		if rateLimited {
			ttl = retryTTL
		}
		entry := quotaCacheEntry{
			baseHash:  key.baseHash,
			authHash:  key.authHash,
			expiresAt: now.Add(ttl),
			outcome:   outcome.clone(),
		}
		q.entries[key.requestHash] = entry
		flight.expiresAt = entry.expiresAt
	}
	if rateLimited && !outcome.uncacheable && !outcome.callerCanceled {
		backoffTTL := retryTTL
		backoff := quotaBackoff{
			requestHash: key.requestHash,
			authHash:    key.authHash,
			expiresAt:   now.Add(backoffTTL),
			outcome:     outcome.clone(),
		}
		if existing, ok := q.backoffs[key.backoffHash]; ok && existing.expiresAt.After(backoff.expiresAt) {
			backoff = existing
		}
		q.backoffs[key.backoffHash] = backoff
	}
	flight.outcome = outcome.clone()
	close(flight.done)
	q.mu.Unlock()
	return outcome
}

func (q *apiCallQuotaCache) ensureMapsLocked() {
	if q.entries == nil {
		q.entries = make(map[string]quotaCacheEntry)
	}
	if q.flights == nil {
		q.flights = make(map[string]*quotaFlight)
	}
	if q.backoffs == nil {
		q.backoffs = make(map[string]quotaBackoff)
	}
}

func (q *apiCallQuotaCache) purgeExpiredLocked(now time.Time) {
	for hash, entry := range q.entries {
		if !now.Before(entry.expiresAt) {
			delete(q.entries, hash)
		}
	}
	for hash, backoff := range q.backoffs {
		if !now.Before(backoff.expiresAt) {
			delete(q.backoffs, hash)
		}
	}
}

func (q *apiCallQuotaCache) retryAfterForOutcome(outcome quotaCallOutcome, now time.Time) (time.Duration, bool) {
	if outcome.retryAfterProvided {
		if outcome.retryAfter > 0 {
			return outcome.retryAfter, true
		}
		return quota429FallbackTTL, false
	}
	if outcome.response.StatusCode == http.StatusTooManyRequests {
		if retryAfter, ok := parseRetryAfter(outcome.response.Header, now); ok && retryAfter > 0 {
			return retryAfter, true
		}
	}
	return quota429FallbackTTL, false
}

func nonNegativeDuration(value time.Duration) time.Duration {
	if value < 0 {
		return 0
	}
	return value
}

func (q *apiCallQuotaCache) replayOutcome(outcome quotaCallOutcome, expiresAt, now time.Time) quotaCallOutcome {
	outcome.fromCache = true
	// CPAMC derives provider clock offset from Date. Advance a cached Date by
	// its residence time so refreshing cannot move quota countdowns backwards.
	if outcome.hasResponse && !outcome.cachedAt.IsZero() && now.After(outcome.cachedAt) {
		for key, values := range outcome.response.Header {
			if !strings.EqualFold(key, "Date") || len(values) == 0 {
				continue
			}
			if date, errParse := http.ParseTime(values[0]); errParse == nil {
				outcome.response.Header[key] = []string{date.Add(now.Sub(outcome.cachedAt)).UTC().Format(http.TimeFormat)}
			}
			break
		}
	}
	if !outcome.hasResponse || outcome.response.StatusCode != http.StatusTooManyRequests {
		return outcome
	}
	remaining := expiresAt.Sub(now)
	if remaining < 0 {
		remaining = 0
	}
	seconds := int64(remaining / time.Second)
	if remaining > 0 && remaining%time.Second != 0 {
		seconds++
	}
	outcome.response.Header = setRetryAfterHeader(outcome.response.Header, strconv.FormatInt(seconds, 10))
	return outcome
}

// invalidateAuth drops cached quota responses for one credential. In-flight
// calls are allowed to finish, but their result is not admitted after an
// invalidation (for example, after a Codex reset-credit consume succeeds).
func (q *apiCallQuotaCache) invalidateAuth(authHash string) {
	if q == nil || authHash == "" {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.ensureMapsLocked()
	for requestHash, entry := range q.entries {
		if entry.authHash == authHash {
			delete(q.entries, requestHash)
		}
	}
	for requestHash, flight := range q.flights {
		if flight.authHash == authHash {
			flight.invalidated = true
			delete(q.flights, requestHash)
		}
	}
}

// invalidateRequest drops one cached response and prevents its in-flight
// result from being admitted after an explicit management refresh. Provider
// rate-limit backoff remains in force for the credential.
func (q *apiCallQuotaCache) invalidateRequest(requestHash string) {
	if q == nil || requestHash == "" {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.ensureMapsLocked()
	hashes := []string{requestHash}
	if isSharedClaudeUsageRequest(requestHash) {
		hashes = append(hashes, requestHash+claudeResetReconcileSuffix)
	}
	for _, hash := range hashes {
		delete(q.entries, hash)
		if flight, ok := q.flights[hash]; ok {
			flight.invalidated = true
			delete(q.flights, hash)
		}
	}
}

type apiCallRateLimitError struct {
	retryAfter         time.Duration
	retryAfterProvided bool
}

func (e *apiCallRateLimitError) Error() string {
	return "upstream request rate limited"
}

func quotaRateLimitFromError(err error) (time.Duration, bool, bool) {
	var rateLimitErr *apiCallRateLimitError
	if !errors.As(err, &rateLimitErr) || rateLimitErr == nil {
		return 0, false, false
	}
	return nonNegativeDuration(rateLimitErr.retryAfter), rateLimitErr.retryAfterProvided, true
}

// parseRetryAfter supports both RFC 7231 forms: delta-seconds and HTTP-date.
// Elapsed deadlines parse as zero; callers choose a fallback when no positive
// retry delay remains. Malformed or overflowing values fail parsing.
func parseRetryAfter(headers map[string][]string, now time.Time) (time.Duration, bool) {
	var raw string
	for key, values := range headers {
		if !strings.EqualFold(key, "Retry-After") || len(values) == 0 {
			continue
		}
		raw = strings.TrimSpace(values[0])
		break
	}
	if raw == "" {
		return 0, false
	}
	if isRetryAfterDeltaSeconds(raw) {
		seconds, errParse := strconv.ParseInt(raw, 10, 64)
		if errParse != nil {
			return 0, false
		}
		if seconds > math.MaxInt64/int64(time.Second) {
			return 0, false
		}
		return time.Duration(seconds) * time.Second, true
	}
	when, errParse := http.ParseTime(raw)
	if errParse != nil {
		return 0, false
	}
	if when.Before(now) {
		return 0, true
	}
	return when.Sub(now), true
}

func isRetryAfterDeltaSeconds(raw string) bool {
	if raw == "" {
		return false
	}
	for _, char := range raw {
		if char < '0' || char > '9' {
			return false
		}
	}
	return true
}

func setRetryAfterHeader(headers map[string][]string, value string) map[string][]string {
	cloned := cloneResponseHeader(headers)
	if cloned == nil {
		cloned = make(map[string][]string)
	}
	for key := range cloned {
		if strings.EqualFold(key, "Retry-After") {
			cloned[key] = []string{value}
			return cloned
		}
	}
	cloned["Retry-After"] = []string{value}
	return cloned
}

func cloneResponseHeader(headers map[string][]string) map[string][]string {
	if len(headers) == 0 {
		return nil
	}
	cloned := make(map[string][]string, len(headers))
	for key, values := range headers {
		cloned[key] = append([]string(nil), values...)
	}
	return cloned
}

func quotaAuthIdentityHash(auth *coreauth.Auth, ignoredAttributes ...string) string {
	if auth == nil {
		return digestQuotaKey("quota-auth:none")
	}
	index := strings.TrimSpace(auth.Index)
	if index == "" {
		index = strings.TrimSpace(auth.EnsureIndex())
	}
	var builder strings.Builder
	writeQuotaPart(&builder, "quota-auth-v1")
	writeQuotaPart(&builder, auth.ID)
	writeQuotaPart(&builder, auth.Provider)
	writeQuotaPart(&builder, auth.FileName)
	writeQuotaPart(&builder, index)
	writeQuotaPart(&builder, strconv.FormatUint(auth.RegistrationEpoch, 10))
	attributes := auth.Attributes
	if len(ignoredAttributes) > 0 {
		attributes = maps.Clone(attributes)
		for _, key := range ignoredAttributes {
			delete(attributes, key)
		}
	}
	writeQuotaStringMap(&builder, attributes)
	return digestQuotaKey(builder.String())
}

func quotaBackoffHash(authHash, provider, credentialVersion string) string {
	var builder strings.Builder
	writeQuotaPart(&builder, "quota-backoff-v1")
	writeQuotaPart(&builder, authHash)
	writeQuotaPart(&builder, strings.ToLower(strings.TrimSpace(provider)))
	writeQuotaPart(&builder, credentialVersion)
	return digestQuotaKey(builder.String())
}

func buildQuotaCacheKey(h *Handler, auth *coreauth.Auth, method string, rawURL *url.URL, requestProxyURL string, headers map[string]string, body string) quotaCacheKey {
	authHash := quotaAuthIdentityHash(auth)
	// Reserve edits change routing immediately without lifting provider backoff.
	backoffAuthHash := quotaAuthIdentityHash(auth, coreauth.AttributeQuotaReserve, coreauth.AttributeQuotaReserveBypassKeys)
	provider := ""
	credentialVersion := ""
	epoch := uint64(0)
	if auth != nil {
		provider = strings.ToLower(strings.TrimSpace(auth.Provider))
		credentialVersion = strconv.FormatUint(auth.CredentialVersion, 10)
		if h != nil && h.authManager != nil {
			epoch = h.authManager.QuotaObservationEpoch(auth.ID)
		}
	}
	var authorization strings.Builder
	if provider == "claude" {
		// The Claude resolver uses the token on this snapshot. Include the
		// effective authorization in both response and provider backoff keys.
		authHeaders := make(map[string]string)
		for name, value := range headers {
			if strings.EqualFold(name, "Authorization") {
				authHeaders[name] = strings.ReplaceAll(value, "$TOKEN$", tokenValueForAuth(auth))
			}
		}
		// Shared requests accept different capitalization of Authorization.
		for _, value := range authHeaders {
			if len(authHeaders) == 1 {
				writeQuotaPart(&authorization, value)
			} else {
				writeQuotaStringMap(&authorization, authHeaders)
				break
			}
		}
	}
	var base strings.Builder
	writeQuotaPart(&base, "quota-base-v1")
	writeQuotaPart(&base, authHash)
	writeQuotaPart(&base, authorization.String())
	writeQuotaPart(&base, strconv.FormatUint(epoch, 10))
	writeQuotaPart(&base, credentialVersion)
	writeQuotaPart(&base, strings.ToUpper(strings.TrimSpace(method)))
	if rawURL != nil {
		canonical := *rawURL
		canonical.Scheme = strings.ToLower(canonical.Scheme)
		canonical.Host = strings.ToLower(canonical.Host)
		if query, err := url.ParseQuery(canonical.RawQuery); err == nil {
			canonical.RawQuery = query.Encode()
		}
		writeQuotaPart(&base, canonical.String())
	}
	writeQuotaPart(&base, body)
	writeQuotaPart(&base, quotaProxyFingerprint(h, auth, requestProxyURL))
	var builder strings.Builder
	writeQuotaPart(&builder, "quota-request-v1")
	writeQuotaPart(&builder, authorization.String())
	writeQuotaPart(&builder, authHash)
	writeQuotaPart(&builder, strconv.FormatUint(epoch, 10))
	writeQuotaPart(&builder, credentialVersion)
	writeQuotaPart(&builder, strings.ToUpper(strings.TrimSpace(method)))
	if rawURL != nil {
		writeQuotaPart(&builder, rawURL.String())
	}
	writeQuotaPart(&builder, body)
	writeQuotaPart(&builder, strings.TrimSpace(requestProxyURL))
	writeQuotaStringMap(&builder, headers)
	writeQuotaPart(&builder, quotaProxyFingerprint(h, auth, requestProxyURL))
	backoffHash := quotaBackoffHash(backoffAuthHash, provider, credentialVersion)
	if authorization.Len() != 0 {
		backoffHash = digestQuotaKey(backoffHash + authorization.String())
	}
	return quotaCacheKey{
		requestHash: digestQuotaKey(builder.String()),
		baseHash:    digestQuotaKey(base.String()),
		authHash:    authHash,
		backoffHash: backoffHash,
		resultTTL:   quotaResultTTLForProvider(provider),
	}
}

const (
	sharedClaudeUsageKeyPrefix = "claude-usage:"
	claudeResetReconcileSuffix = ":claude-reset-reconcile"
)

func isSharedClaudeUsageRequest(hash string) bool {
	return strings.HasPrefix(hash, sharedClaudeUsageKeyPrefix) && !strings.HasSuffix(hash, claudeResetReconcileSuffix)
}

func claudeUsageCacheHeaders(headers http.Header) http.Header {
	safe := make(http.Header)
	for _, name := range []string{"Date", "Retry-After"} {
		if values := headers.Values(name); len(values) > 0 {
			safe[name] = slices.Clone(values)
		}
	}
	return safe
}

// shareClaudeUsageKey accepts only credential-bound probes to the fixed upstream
// endpoint. Custom auth, headers, and proxies retain their own cache namespace.
func shareClaudeUsageKey(key *quotaCacheKey, auth *coreauth.Auth, method string, target *url.URL, proxy string, headers map[string]string, body string) bool {
	if auth == nil || !strings.EqualFold(auth.Provider, "claude") || method != http.MethodGet ||
		!exactQuotaURL(target, claudeUsageQuotaURL) || target.User != nil || proxy != "" || body != "" {
		return false
	}
	hasAuth := false
	seen := make(map[string]bool, len(headers))
	for name, value := range headers {
		name = strings.ToLower(name)
		if seen[name] || strings.ContainsAny(value, "\r\n") {
			return false
		}
		seen[name] = true
		switch name {
		case "authorization":
			if token := tokenValueForAuth(auth); token == "" || (value != "Bearer $TOKEN$" && value != "Bearer "+token) {
				return false
			}
			hasAuth = true
		case "anthropic-beta":
			if value != "oauth-2025-04-20" {
				return false
			}
		case "accept":
			if value != "application/json" && value != "*/*" {
				return false
			}
		case "content-type":
			if value != "application/json" {
				return false
			}
		case "user-agent":
			if strings.Contains(value, "$TOKEN$") {
				return false
			}
		default:
			return false
		}
	}
	if !hasAuth {
		return false
	}
	key.requestHash = sharedClaudeUsageKeyPrefix + key.baseHash
	// The shared request hash already coalesces approved header variants. Do
	// not join arbitrary requests that can change the upstream response.
	key.baseHash = ""
	return true
}

type sharedClaudeUsageContextKey struct{}

func quotaResultTTLForProvider(provider string) time.Duration {
	if provider == "claude" {
		return claudeQuotaResultCacheTTL
	}
	return quotaResultCacheTTL
}

func quotaProxyFingerprint(h *Handler, auth *coreauth.Auth, requestProxyURL string) string {
	var builder strings.Builder
	writeQuotaPart(&builder, strings.TrimSpace(requestProxyURL))
	if auth != nil {
		writeQuotaPart(&builder, strings.TrimSpace(auth.ProxyURL))
	}
	if h != nil && h.cfg != nil {
		writeQuotaPart(&builder, strings.TrimSpace(h.cfg.ProxyURL))
		writeQuotaPart(&builder, strings.TrimSpace(proxyURLFromAPIKeyConfig(h.cfg, auth)))
	}
	return builder.String()
}

func writeQuotaStringMap(builder *strings.Builder, values map[string]string) {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		left, right := strings.ToLower(keys[i]), strings.ToLower(keys[j])
		if left == right {
			return keys[i] < keys[j]
		}
		return left < right
	})
	for _, key := range keys {
		writeQuotaPart(builder, strings.ToLower(key))
		writeQuotaPart(builder, values[key])
	}
}

func writeQuotaPart(builder *strings.Builder, value string) {
	value = strings.TrimSpace(value)
	builder.WriteString(strconv.Itoa(len(value)))
	builder.WriteByte(':')
	builder.WriteString(value)
	builder.WriteByte('|')
}

func digestQuotaKey(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

const (
	claudeProfileQuotaURL   = "https://api.anthropic.com/api/oauth/profile"
	claudeUsageQuotaURL     = "https://api.anthropic.com/api/oauth/usage"
	codexUsageQuotaURL      = "https://chatgpt.com/backend-api/wham/usage"
	codexResetCreditsURL    = "https://chatgpt.com/backend-api/wham/rate-limit-reset-credits"
	codexConsumeURL         = "https://chatgpt.com/backend-api/wham/rate-limit-reset-credits/consume"
	kimiUsageQuotaURL       = "https://api.kimi.com/coding/v1/usages"
	kimiAIUsageQuotaURL     = "https://api.kimi.ai/coding/v1/usages"
	xaiWeeklyQuotaURL       = "https://cli-chat-proxy.grok.com/v1/billing?format=credits"
	xaiMonthlyQuotaURL      = "https://cli-chat-proxy.grok.com/v1/billing"
	xaiProfileQuotaURL      = "https://api.x.ai/v1/me"
	xaiHealthURL            = "https://api.x.ai/v1/chat/completions"
	xaiHealthModel          = "grok-4.5"
	antigravityCodeAssist   = "https://daily-cloudcode-pa.googleapis.com/v1internal:loadCodeAssist"
	opencodeGoUsageQuotaURL = "https://opencode.ai/zen/go/v1/usage"
)

var antigravityQuotaHosts = map[string]struct{}{
	"daily-cloudcode-pa.googleapis.com":         {},
	"daily-cloudcode-pa.sandbox.googleapis.com": {},
	"cloudcode-pa.googleapis.com":               {},
}

func classifyQuotaRequest(auth *coreauth.Auth, method string, rawURL *url.URL, body string) quotaRequestKind {
	if auth == nil || rawURL == nil {
		return quotaRequestNotCacheable
	}
	provider := strings.ToLower(strings.TrimSpace(auth.Provider))
	method = strings.ToUpper(strings.TrimSpace(method))
	if method == http.MethodGet {
		usageProbe := coreauth.QuotaRecoveryProviderForAuth(auth)
		if usageProbe == "zai" && exactQuotaURL(rawURL, zaiUsageQuotaURL) {
			return quotaRequestCacheable
		}
		if usageProbe == "opencode-go" && exactQuotaURL(rawURL, opencodeGoUsageQuotaURL) {
			return quotaRequestCacheable
		}
	}
	switch provider {
	case "claude":
		if method == http.MethodGet && exactQuotaURL(rawURL, claudeProfileQuotaURL, claudeUsageQuotaURL, claudeResetGrantsQuotaURL) {
			return quotaRequestCacheable
		}
		if method == http.MethodPost && rawURL != nil {
			parts := strings.Split(rawURL.EscapedPath(), "/")
			if len(parts) == 5 && parts[1] == "api" && parts[2] == "organizations" && parts[3] != "" && parts[4] == "reset_rate_limits" && exactQuotaURL(rawURL, "https://api.anthropic.com"+rawURL.EscapedPath()) {
				return quotaRequestClaudeReset
			}
		}
	case "codex":
		if method == http.MethodGet && exactQuotaURL(rawURL, codexUsageQuotaURL, codexResetCreditsURL) {
			return quotaRequestCacheable
		}
		if method == http.MethodPost && exactQuotaURL(rawURL, codexConsumeURL) {
			return quotaRequestCodexConsume
		}
	case "kiro":
		for _, target := range []string{kiroUsageLimitsURL(auth), kiroQuotaReserveURL(auth)} {
			expected, err := url.Parse(target)
			if method == http.MethodGet && err == nil && rawURL.Fragment == "" && strings.EqualFold(rawURL.Scheme, expected.Scheme) && strings.EqualFold(rawURL.Host, expected.Host) && rawURL.EscapedPath() == expected.EscapedPath() {
				actualQuery, actualErr := url.ParseQuery(rawURL.RawQuery)
				expectedQuery, expectedErr := url.ParseQuery(expected.RawQuery)
				if actualErr == nil && expectedErr == nil && actualQuery.Encode() == expectedQuery.Encode() {
					return quotaRequestCacheable
				}
			}
		}
	case "opendesign":
		if method == http.MethodGet && exactQuotaURL(rawURL, opendesignQuotaURL(auth)) {
			return quotaRequestCacheable
		}
	case "kimi":
		if method == http.MethodGet && exactQuotaURL(rawURL, kimiUsageQuotaURL, kimiAIUsageQuotaURL) {
			return quotaRequestCacheable
		}
	case "xai":
		if method == http.MethodGet && exactQuotaURL(rawURL, xaiWeeklyQuotaURL, xaiMonthlyQuotaURL, xaiProfileQuotaURL) {
			return quotaRequestCacheable
		}
		if method == http.MethodPost && exactQuotaURL(rawURL, xaiHealthURL) && isXAIHealthProbe(body) {
			return quotaRequestCacheable
		}
	case "antigravity":
		if method == http.MethodPost && exactQuotaURL(rawURL, antigravityCodeAssist) {
			return quotaRequestCacheable
		}
		if method == http.MethodPost && isAntigravityQuotaURL(rawURL) {
			return quotaRequestCacheable
		}
	}
	return quotaRequestNotCacheable
}

func exactQuotaURL(rawURL *url.URL, candidates ...string) bool {
	if rawURL == nil || rawURL.Fragment != "" {
		return false
	}
	for _, candidate := range candidates {
		parsed, errParse := url.Parse(candidate)
		if errParse != nil {
			continue
		}
		if strings.EqualFold(rawURL.Scheme, parsed.Scheme) &&
			strings.EqualFold(rawURL.Host, parsed.Host) &&
			rawURL.EscapedPath() == parsed.EscapedPath() &&
			rawURL.RawQuery == parsed.RawQuery {
			return true
		}
	}
	return false
}

func isAntigravityQuotaURL(rawURL *url.URL) bool {
	if rawURL == nil || !strings.EqualFold(rawURL.Scheme, "https") || rawURL.Fragment != "" {
		return false
	}
	if _, ok := antigravityQuotaHosts[strings.ToLower(rawURL.Host)]; !ok {
		return false
	}
	return rawURL.EscapedPath() == "/v1internal:retrieveUserQuotaSummary" && rawURL.RawQuery == ""
}

func isXAIHealthProbe(body string) bool {
	var payload map[string]json.RawMessage
	if errUnmarshal := json.Unmarshal([]byte(body), &payload); errUnmarshal != nil || len(payload) != 4 {
		return false
	}
	var model string
	if errUnmarshal := json.Unmarshal(payload["model"], &model); errUnmarshal != nil || model != xaiHealthModel {
		return false
	}
	var messages []json.RawMessage
	if errUnmarshal := json.Unmarshal(payload["messages"], &messages); errUnmarshal != nil || len(messages) != 1 {
		return false
	}
	var message map[string]json.RawMessage
	if errUnmarshal := json.Unmarshal(messages[0], &message); errUnmarshal != nil || len(message) != 2 {
		return false
	}
	var role, content string
	if errUnmarshal := json.Unmarshal(message["role"], &role); errUnmarshal != nil || role != "user" {
		return false
	}
	if errUnmarshal := json.Unmarshal(message["content"], &content); errUnmarshal != nil || content != "ping" {
		return false
	}
	var maxTokens int
	if errUnmarshal := json.Unmarshal(payload["max_tokens"], &maxTokens); errUnmarshal != nil || maxTokens != 1 {
		return false
	}
	if !bytes.Equal(bytes.TrimSpace(payload["stream"]), []byte("false")) {
		return false
	}
	return true
}

// quotaCallOutcomeFromTokenError turns credential acquisition failures into
// the same generic management response as before while retaining a provider
// rate-limit deadline for the quota cache.
func quotaCallOutcomeFromTokenError(err error) quotaCallOutcome {
	retryAfter, retryAfterProvided, rateLimited := quotaRateLimitFromError(err)
	return quotaCallOutcome{
		outerStatus:        http.StatusBadRequest,
		outerError:         "auth token refresh failed",
		rateLimited:        rateLimited,
		retryAfter:         retryAfter,
		retryAfterProvided: retryAfterProvided,
	}
}
