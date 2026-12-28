// Package management provides the management API handlers and middleware
// for configuring the server and managing auth files.
package management

import (
	"context"
	"crypto/subtle"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/buildinfo"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/timeline"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/pluginhost"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/pluginstore"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/storageusage"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/usagelimit"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v8/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
	"golang.org/x/crypto/bcrypt"
)

type attemptInfo struct {
	count        int
	blockedUntil time.Time
	lastActivity time.Time // track last activity for cleanup
}

// attemptCleanupInterval controls how often stale IP entries are purged
const attemptCleanupInterval = 1 * time.Hour

// attemptMaxIdleTime controls how long an IP can be idle before cleanup
const attemptMaxIdleTime = 2 * time.Hour

// Handler aggregates config reference, persistence path and helpers.
type Handler struct {
	clickHouse clickHouseHandle

	cfg            *config.Config
	configFilePath string
	mu             sync.Mutex
	// manualResetClaims holds one *sync.Mutex per credential ID; see lockManualResetClaim.
	manualResetClaims sync.Map
	// manualResetPoolLocks holds one *sync.Mutex per provider; see lockManualResetPool.
	manualResetPoolLocks        sync.Map
	authStatusMu                sync.Mutex
	reloadMu                    sync.Mutex
	reloadGeneration            uint64
	appliedReloadGeneration     uint64
	attemptsMu                  sync.Mutex
	failedAttempts              map[string]*attemptInfo // keyed by client IP
	quotaCacheMu                sync.Mutex
	quotaCache                  *apiCallQuotaCache
	authManager                 *coreauth.Manager
	managementAvailable         func() bool
	tokenStore                  coreauth.Store
	localPassword               string
	allowRemoteOverride         bool
	envSecret                   string
	logDir                      string
	storageUsage                storageusage.Meter
	postAuthHook                coreauth.PostAuthHook
	postAuthPersistHook         coreauth.PostAuthHook
	pluginHost                  *pluginhost.Host
	usageLimitTracker           *usagelimit.Tracker
	analytics                   cpauk.Service
	analyticsResponseCache      *analyticsResponseCache
	analyticsViewers            *AnalyticsViewerStore
	analyticsViewerAvailable    bool
	benchmarks                  *benchmark.Service
	timeline                    *timeline.Service
	analyticsAdminLimiter       *analyticsAdminRateLimiter
	configReloadHook            func(context.Context, *config.Config)
	pluginStoreRegistryURL      string
	pluginStoreHTTPClient       pluginstore.HTTPDoer
	pluginStoreRateLimiter      *pluginstore.GitHubRateLimiter
	pluginReleases              pluginReleaseCache
	siwcOAuthFactory            func(*config.Config, string) siwcOAuthService
	siwcCommitMu                sync.Mutex
	authCache                   managementAuthCache
	v8AuthUploadMu              sync.Mutex
	pluginLoginSaveMu           sync.Mutex
	referenceCaptureMu          sync.Mutex
	claudeReferenceCapture      OAuthReferenceCaptureFunc
	antigravityReferenceCapture OAuthReferenceCaptureFunc
}

// OAuthReferenceCaptureFunc runs a forced private provider reference capture and reports
// user-safe progress messages as the capture advances.
type OAuthReferenceCaptureFunc func(context.Context, *config.Config, func(string)) error

// getQuotaCache returns the handler-local quota request cache, creating it on
// first use. The cache intentionally has no background cleanup goroutine;
// expired state is removed when a request accesses it.
func (h *Handler) getQuotaCache() *apiCallQuotaCache {
	if h == nil {
		return nil
	}
	h.quotaCacheMu.Lock()
	defer h.quotaCacheMu.Unlock()
	if h.quotaCache == nil {
		h.quotaCache = newAPICallQuotaCache(nil)
	}
	return h.quotaCache
}

type configReloadSnapshot struct {
	cfg        *config.Config
	generation uint64
}

// NewHandler creates a new management handler instance.
func NewHandler(cfg *config.Config, configFilePath string, manager *coreauth.Manager) *Handler {
	envSecret, _ := os.LookupEnv("MANAGEMENT_PASSWORD")
	envSecret = strings.TrimSpace(envSecret)

	h := &Handler{
		cfg:                   cfg.CloneForRuntime(),
		configFilePath:        configFilePath,
		failedAttempts:        make(map[string]*attemptInfo),
		analyticsAdminLimiter: newAnalyticsAdminRateLimiter(),
		authManager:           manager,
		tokenStore:            sdkAuth.GetTokenStore(),
		allowRemoteOverride:   envSecret != "",
		envSecret:             envSecret,
	}
	h.startAttemptCleanup()
	return h
}

// startAttemptCleanup launches a background goroutine that periodically
// removes stale IP entries from failedAttempts to prevent memory leaks.
func (h *Handler) startAttemptCleanup() {
	go func() {
		ticker := time.NewTicker(attemptCleanupInterval)
		defer ticker.Stop()
		for range ticker.C {
			h.purgeStaleAttempts()
		}
	}()
}

// purgeStaleAttempts removes IP entries that have been idle beyond attemptMaxIdleTime
// and whose ban (if any) has expired.
func (h *Handler) purgeStaleAttempts() {
	now := time.Now()
	h.attemptsMu.Lock()
	defer h.attemptsMu.Unlock()
	for ip, ai := range h.failedAttempts {
		// Skip if still banned
		if !ai.blockedUntil.IsZero() && now.Before(ai.blockedUntil) {
			continue
		}
		// Remove if idle too long
		if now.Sub(ai.lastActivity) > attemptMaxIdleTime {
			delete(h.failedAttempts, ip)
		}
	}
}

// NewHandler creates a new management handler instance.
func NewHandlerWithoutConfigFilePath(cfg *config.Config, manager *coreauth.Manager) *Handler {
	return NewHandler(cfg, "", manager)
}

// SetConfig updates the in-memory config reference when the server hot-reloads.
// A config parsed from an older version of the config file is ignored: a later
// save already changed the file, and the reload for that save publishes it.
func (h *Handler) SetConfig(cfg *config.Config) {
	if h == nil {
		return
	}
	cloned := cfg.CloneForRuntime()
	h.mu.Lock()
	if h.isStaleConfigFileSnapshotLocked(cloned) {
		log.Debug("management: ignoring config reload parsed from an older config file version")
		h.mu.Unlock()
		return
	}
	prevSecretHash := ""
	if h.cfg != nil {
		prevSecretHash = h.cfg.RemoteManagement.SecretKey
	}
	h.cfg = cloned
	nextSecretHash := ""
	if cloned != nil {
		nextSecretHash = cloned.RemoteManagement.SecretKey
	}
	if prevSecretHash != nextSecretHash {
		h.authCache.invalidate()
	}
	h.analyticsResponseCache = nil
	h.mu.Unlock()
}

// InvalidateAnalyticsViewerSessions durably revokes viewer cookies before a
// configuration reload is published. A persistence failure rejects the reload
// so existing sessions cannot retain a scope from a configuration that CPA has
// already applied.
func (h *Handler) InvalidateAnalyticsViewerSessions() error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	viewerStore := h.analyticsViewers
	h.mu.Unlock()
	if viewerStore != nil {
		if errInvalidate := viewerStore.InvalidateSessions(); errInvalidate != nil {
			return fmt.Errorf("invalidate analytics viewer sessions: %w", errInvalidate)
		}
	}
	return nil

}

// configSnapshot returns an independent copy of h.cfg under h.mu, for code that runs outside the request holding it.
func (h *Handler) configSnapshot() *config.Config {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cfg == nil {
		return nil
	}
	if cloned := h.cfg.CloneForRuntime(); cloned != nil {
		return cloned
	}
	copied := *h.cfg
	return &copied
}

// pluginHostSnapshot reads h.pluginHost under h.mu.
func (h *Handler) pluginHostSnapshot() *pluginhost.Host {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.pluginHost
}

// oauthConfigWithProxy returns a configuration snapshot for an OAuth session.
// When proxyURL is non-empty, it returns a cloned config with ProxyURL overridden
// without mutating the shared handler configuration.
func (h *Handler) oauthConfigWithProxy(proxyURL string) *config.Config {
	cfg := h.configSnapshot()
	proxyURL = strings.TrimSpace(proxyURL)
	if proxyURL == "" {
		return cfg
	}
	if cfg == nil {
		return &config.Config{
			SDKConfig: config.SDKConfig{ProxyURL: proxyURL},
		}
	}
	cfg.ProxyURL = proxyURL
	return cfg
}

// isStaleConfigFileSnapshotLocked reports whether cfg was parsed from config file
// bytes that are no longer on disk. Management saves hold h.mu, so none can land
// during the check. Callers must hold h.mu.
func (h *Handler) isStaleConfigFileSnapshotLocked(cfg *config.Config) bool {
	if cfg == nil || cfg.SourceHash == "" || h.configFilePath == "" {
		return false
	}
	data, errRead := config.ReadConfigFile(h.configFilePath)
	if errRead != nil {
		return false
	}
	return config.ComputeSourceHash(data) != cfg.SourceHash
}

// SetManagementAvailable sets the server's gate for whether the Management API serves at all (off
// in Home mode or without a management secret). Long-lived responses check it while they run.
func (h *Handler) SetManagementAvailable(available func() bool) {
	h.mu.Lock()
	h.managementAvailable = available
	h.mu.Unlock()
}

// SetAuthManager updates the auth manager reference used by management endpoints.
func (h *Handler) SetAuthManager(manager *coreauth.Manager) {
	if h == nil {
		return
	}
	h.mu.Lock()
	if h.authManager != manager {
		h.authManager = manager
	}
	h.mu.Unlock()
	if manager != nil {
		manager.SetQuotaRecoveryRefresher(h.RefreshQuotaForRouting)
		manager.SetQuotaReserveProber(h.QuotaReserveBars)
	}
}

// SetPluginHost updates the plugin host used by plugin-backed management endpoints.
func (h *Handler) SetPluginHost(host *pluginhost.Host) {
	if h == nil {
		return
	}
	h.mu.Lock()
	if h.pluginHost != host {
		h.pluginHost = host
	}
	h.mu.Unlock()
}

// SetUsageLimitTracker updates the tracker used by the API key limits endpoint.
func (h *Handler) SetUsageLimitTracker(tracker *usagelimit.Tracker) {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.usageLimitTracker = tracker
	h.mu.Unlock()
}

// SetAnalyticsService updates the failure-isolated analytics facade used by
// management handlers. The service remains optional and never gates CPA.
func (h *Handler) SetAnalyticsService(service cpauk.Service) {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.analytics = service
	h.analyticsResponseCache = nil
	h.mu.Unlock()
}

// SetAnalyticsViewerStore installs the durable hash-only viewer credential
// store used by management and scoped-viewer routes.
func (h *Handler) SetAnalyticsViewerStore(store *AnalyticsViewerStore) {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.analyticsViewers = store
	h.mu.Unlock()
}

func (h *Handler) SetAnalyticsViewerAvailable(available bool) {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.analyticsViewerAvailable = available
	h.mu.Unlock()
}

// SetConfigReloadHook updates the callback used after management saves config changes.
func (h *Handler) SetConfigReloadHook(hook func(context.Context, *config.Config)) {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.configReloadHook = hook
	h.mu.Unlock()
}

// SetClaudeReferenceCapture installs the service-owned Claude reference capture operation.
func (h *Handler) SetClaudeReferenceCapture(capture OAuthReferenceCaptureFunc) {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.claudeReferenceCapture = capture
	h.mu.Unlock()
}

// SetAntigravityReferenceCapture installs the service-owned Antigravity reference capture.
func (h *Handler) SetAntigravityReferenceCapture(capture OAuthReferenceCaptureFunc) {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.antigravityReferenceCapture = capture
	h.mu.Unlock()
}

// reloadSnapshotConfigLocked clones the runtime config and assigns a reload generation.
// Callers must hold h.mu.
func (h *Handler) reloadSnapshotConfigLocked() configReloadSnapshot {
	if h == nil || h.cfg == nil {
		return configReloadSnapshot{}
	}
	h.reloadGeneration++
	return configReloadSnapshot{
		cfg:        h.cfg.CloneForRuntime(),
		generation: h.reloadGeneration,
	}
}

// saveConfigAndSnapshotLocked saves h.cfg and returns a full runtime config snapshot.
// Callers must hold h.mu.
func (h *Handler) saveConfigAndSnapshotLocked(c *gin.Context) (configReloadSnapshot, bool) {
	if errSave := config.SaveConfigPreserveComments(h.configFilePath, h.cfg, c.GetBool(ConfigV8ContextKey)); errSave != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": fmt.Sprintf("failed to save config: %v", errSave)})
		return configReloadSnapshot{}, false
	}
	return h.reloadSnapshotConfigLocked(), true
}

// reloadConfigAfterManagementSave reloads from an independent config snapshot.
// Callers must pass a full Config clone captured immediately after a successful save.
func (h *Handler) reloadConfigAfterManagementSave(ctx context.Context, snapshot configReloadSnapshot) {
	if h == nil || snapshot.cfg == nil || snapshot.generation == 0 {
		return
	}
	h.reloadMu.Lock()
	defer h.reloadMu.Unlock()

	h.mu.Lock()
	if snapshot.generation < h.appliedReloadGeneration {
		h.mu.Unlock()
		return
	}
	hook := h.configReloadHook
	host := h.pluginHost
	h.mu.Unlock()
	if hook != nil {
		hook(ctx, snapshot.cfg)
	} else if host != nil {
		host.ApplyConfig(ctx, snapshot.cfg)
	}

	h.mu.Lock()
	if snapshot.generation > h.appliedReloadGeneration {
		h.appliedReloadGeneration = snapshot.generation
	}
	h.mu.Unlock()
}

// reloadConfigAfterManagementSaveAsync reloads from an independent config snapshot.
// Callers must pass a full Config clone captured immediately after a successful save.
func (h *Handler) reloadConfigAfterManagementSaveAsync(ctx context.Context, snapshot configReloadSnapshot) {
	if h == nil || snapshot.cfg == nil || snapshot.generation == 0 {
		return
	}
	reloadCtx := context.Background()
	if ctx != nil {
		reloadCtx = context.WithoutCancel(ctx)
	}
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				log.WithField("panic", recovered).Error("management: async config reload panicked")
			}
		}()
		h.reloadConfigAfterManagementSave(reloadCtx, snapshot)
	}()
}

// SetLocalPassword configures the runtime-local password accepted for localhost requests.
func (h *Handler) SetLocalPassword(password string) { h.localPassword = password }

// SetLogDirectory updates the directory where main.log should be looked up.
func (h *Handler) SetLogDirectory(dir string) {
	if dir == "" {
		return
	}
	if !filepath.IsAbs(dir) {
		if abs, err := filepath.Abs(dir); err == nil {
			dir = abs
		}
	}
	h.logDir = dir
}

// SetPostAuthHook registers a hook to be called after auth record creation but before persistence.
func (h *Handler) SetPostAuthHook(hook coreauth.PostAuthHook) {
	h.postAuthHook = hook
}

// SetPostAuthPersistHook registers a hook to be called after auth persistence.
func (h *Handler) SetPostAuthPersistHook(hook coreauth.PostAuthHook) {
	h.postAuthPersistHook = hook
}

// Middleware enforces access control for management endpoints.
// All requests (local and remote) require a valid management key.
// Additionally, remote access requires allow-remote-management=true.
func (h *Handler) Middleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Header("X-CPA-VERSION", buildinfo.Version)
		c.Header("X-CPA-COMMIT", buildinfo.Commit)
		c.Header("X-CPA-BUILD-DATE", buildinfo.BuildDate)
		c.Header("X-CPA-SUPPORT-PLUGIN", pluginhost.SupportPluginHeaderValue())

		clientIP := c.ClientIP()
		localClient := clientIP == "127.0.0.1" || clientIP == "::1"

		snapshot := h.managementAuthSnapshot()
		scope, allowed, statusCode, errMsg := h.checkManagementScopeWithSnapshot(snapshot, clientIP, localClient, providedManagementKey(c), true)
		if !allowed {
			userAgent, method, path := "", "", ""
			if c.Request != nil {
				userAgent = c.Request.UserAgent()
				method = c.Request.Method
				path = c.Request.URL.Path
			}
			h.logManagementAuthFailure(clientIP, userAgent, method, path, statusCode, errMsg)
			c.AbortWithStatusJSON(statusCode, gin.H{"error": errMsg})
			return
		}
		c.Set(managementScopeContextKey, scope)
		if scope == config.ManagementScopeReadOnly && !readOnlyManagementRoute(c) {
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "read-only management key"})
			return
		}
		if c.Request.Method != http.MethodOptions {
			setHeader := func(id string) { c.Header(ServerIDHeader, id) }
			setHeader(snapshot.serverID)
			c.Set(managementIdentityKey, managementIdentity{id: snapshot.serverID, setHeader: setHeader})
		}
		c.Next()
	}
}

// providedManagementKey reads Authorization: Bearer <key>, a bare Authorization value, or
// X-Management-Key.
func providedManagementKey(c *gin.Context) string {
	var provided string
	if ah := c.GetHeader("Authorization"); ah != "" {
		parts := strings.SplitN(ah, " ", 2)
		if len(parts) == 2 && strings.ToLower(parts[0]) == "bearer" {
			provided = parts[1]
		} else {
			provided = ah
		}
	}
	if provided == "" {
		provided = c.GetHeader("X-Management-Key")
	}
	return provided
}

// managementAuthState fingerprints the settings that decide management access, so long-lived
// responses can tell when to authenticate their caller again.
func (h *Handler) managementAuthState() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cfg == nil {
		return ""
	}
	remote := h.cfg.RemoteManagement
	var b strings.Builder
	fmt.Fprintf(&b, "%t\x00%s", remote.AllowRemote, remote.SecretKey)
	for _, key := range remote.Keys {
		fmt.Fprintf(&b, "\x00%s\x00%s", key.Scope, key.SecretKey)
	}
	return b.String()
}

type managementAuthConfig struct {
	allowRemote bool
	secretHash  string
	serverID    string
	keys        []config.ManagementKey
}

func (h *Handler) managementAuthSnapshot() managementAuthConfig {
	if h == nil {
		return managementAuthConfig{}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cfg == nil {
		return managementAuthConfig{}
	}
	return managementAuthConfig{
		allowRemote: h.cfg.RemoteManagement.AllowRemote,
		secretHash:  h.cfg.RemoteManagement.SecretKey,
		serverID:    h.cfg.ServerID,
		keys:        append([]config.ManagementKey(nil), h.cfg.RemoteManagement.Keys...),
	}
}

// AuthenticateManagementKey verifies the provided management key for the given client.
// It mirrors the behaviour of Middleware() so non-HTTP callers can reuse the same logic.
func (h *Handler) AuthenticateManagementKey(clientIP string, localClient bool, provided string) (bool, int, string) {
	scope, allowed, status, message := h.authenticateManagementScope(clientIP, localClient, provided)
	if !allowed {
		h.logManagementAuthFailure(clientIP, "", "", "", status, message)
	}
	if allowed && scope != config.ManagementScopeFullAccess {
		return false, http.StatusForbidden, "full-access management key required"
	}
	return allowed, status, message
}

// logManagementAuthFailure records only request metadata and the public failure reason.
// The supplied management key is never passed here or written to logs.
func (h *Handler) logManagementAuthFailure(clientIP, userAgent, method, path string, statusCode int, reason string) {
	fields := log.Fields{
		"status": statusCode,
		"reason": reason,
	}
	if clientIP = strings.TrimSpace(clientIP); clientIP != "" {
		fields["client_ip"] = clientIP
	}
	if userAgent = strings.TrimSpace(userAgent); userAgent != "" {
		const maxUserAgentLogBytes = 512
		if len(userAgent) > maxUserAgentLogBytes {
			userAgent = userAgent[:maxUserAgentLogBytes]
		}
		fields["user_agent"] = userAgent
	}
	if method != "" {
		fields["method"] = method
	}
	if path != "" {
		fields["path"] = path
	}
	if h != nil {
		now := time.Now()
		h.attemptsMu.Lock()
		if ai := h.failedAttempts[clientIP]; ai != nil && now.Before(ai.blockedUntil) {
			fields["blocked_until"] = ai.blockedUntil.UTC().Format(time.RFC3339)
		}
		h.attemptsMu.Unlock()
	}
	entry := log.WithFields(fields)
	if reason == "missing management key" {
		entry.Debug("management authentication failed")
		return
	}
	entry.Warn("management authentication failed")
}

func (h *Handler) authenticateManagementScope(clientIP string, localClient bool, provided string) (string, bool, int, string) {
	return h.checkManagementScope(clientIP, localClient, provided, true)
}

// checkManagementScope matches a management key. With record, it is a login attempt: IP bans
// apply and failures count toward one. Without, it re-checks a caller who already authenticated
// (a long-lived stream) and leaves the attempt counters alone.
func (h *Handler) checkManagementScope(clientIP string, localClient bool, provided string, record bool) (string, bool, int, string) {
	const maxFailures = 5
	const banDuration = 30 * time.Minute

	return h.checkManagementScopeWithSnapshot(h.managementAuthSnapshot(), clientIP, localClient, provided, record)
}

func (h *Handler) checkManagementScopeWithSnapshot(cfg managementAuthConfig, clientIP string, localClient bool, provided string, record bool) (string, bool, int, string) {
	const maxFailures = 5
	const banDuration = 30 * time.Minute
	if h == nil {
		return "", false, http.StatusForbidden, "remote management disabled"
	}
	allowRemote := cfg.allowRemote || h.allowRemoteOverride
	secretHash := cfg.secretHash
	keys := cfg.keys
	envSecret := h.envSecret

	now := time.Now()
	h.attemptsMu.Lock()
	ai := h.failedAttempts[clientIP]
	if record && ai != nil && !ai.blockedUntil.IsZero() {
		if now.Before(ai.blockedUntil) {
			remaining := ai.blockedUntil.Sub(now).Round(time.Second)
			h.attemptsMu.Unlock()
			return "", false, http.StatusForbidden, fmt.Sprintf("IP banned due to too many failed attempts. Try again in %s", remaining)
		}
		// Ban expired, reset state
		ai.blockedUntil = time.Time{}
		ai.count = 0
	}
	h.attemptsMu.Unlock()

	if !localClient && !allowRemote {
		return "", false, http.StatusForbidden, "remote management disabled"
	}

	fail := func() {
		if !record {
			return
		}
		h.attemptsMu.Lock()
		aip := h.failedAttempts[clientIP]
		if aip == nil {
			aip = &attemptInfo{}
			h.failedAttempts[clientIP] = aip
		}
		aip.count++
		aip.lastActivity = time.Now()
		if aip.count >= maxFailures {
			aip.blockedUntil = time.Now().Add(banDuration)
			aip.count = 0
		}
		h.attemptsMu.Unlock()
	}

	reset := func() {
		if !record {
			return
		}
		h.attemptsMu.Lock()
		if ai := h.failedAttempts[clientIP]; ai != nil {
			ai.count = 0
			ai.blockedUntil = time.Time{}
		}
		h.attemptsMu.Unlock()
	}

	if secretHash == "" && envSecret == "" && len(keys) == 0 && (!localClient || h.localPassword == "") {
		return "", false, http.StatusForbidden, "remote management key not set"
	}

	if provided == "" {
		// Missing credentials are common for unauthenticated discovery and protocol
		// probes. Only a wrong non-empty key is evidence of a failed login attempt.
		return "", false, http.StatusUnauthorized, "missing management key"
	}

	if localClient {
		if lp := h.localPassword; lp != "" {
			if subtle.ConstantTimeCompare([]byte(provided), []byte(lp)) == 1 {
				reset()
				return config.ManagementScopeFullAccess, true, 0, ""
			}
		}
	}

	if envSecret != "" && subtle.ConstantTimeCompare([]byte(provided), []byte(envSecret)) == 1 {
		reset()
		return config.ManagementScopeFullAccess, true, 0, ""
	}

	if secretHash != "" && h.authCache.verify(secretHash, provided) {
		reset()
		return config.ManagementScopeFullAccess, true, 0, ""
	}
	// If duplicate credentials have different scopes, the least privilege wins.
	matchedScope := ""
	for _, key := range keys {
		if !config.ValidManagementScope(key.Scope) || key.SecretKey == "" {
			continue
		}
		if bcrypt.CompareHashAndPassword([]byte(key.SecretKey), []byte(provided)) == nil {
			if matchedScope == "" || key.Scope == config.ManagementScopeReadOnly {
				matchedScope = key.Scope
			}
		}
	}
	if matchedScope != "" {
		reset()
		return matchedScope, true, 0, ""
	}
	fail()
	return "", false, http.StatusUnauthorized, "invalid management key"
}

// persistLocked saves the current in-memory config to disk.
// It expects the caller to hold h.mu.
func (h *Handler) persistLocked(c *gin.Context) bool {
	// Preserve comments when writing
	if err := config.SaveConfigPreserveComments(h.configFilePath, h.cfg, c.GetBool(ConfigV8ContextKey)); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": fmt.Sprintf("failed to save config: %v", err)})
		return false
	}
	snapshot := h.reloadSnapshotConfigLocked()
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
	var reqCtx context.Context
	if c != nil && c.Request != nil {
		reqCtx = c.Request.Context()
	}
	h.reloadConfigAfterManagementSaveAsync(reqCtx, snapshot)
	return true
}

// Helper methods for simple types. The setter and the save run under h.mu, so a
// reload publishing h.cfg cannot replace it between the change and the save.
func (h *Handler) updateBoolField(c *gin.Context, set func(bool)) {
	var body struct {
		Value *bool `json:"value"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	set(*body.Value)
	h.persistLocked(c)
}

func (h *Handler) updateIntField(c *gin.Context, set func(int)) {
	var body struct {
		Value *int `json:"value"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	set(*body.Value)
	h.persistLocked(c)
}

func (h *Handler) updateStringField(c *gin.Context, set func(string)) {
	var body struct {
		Value *string `json:"value"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	set(*body.Value)
	h.persistLocked(c)
}
