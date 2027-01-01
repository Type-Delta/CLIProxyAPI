package management

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	runtimeexecutor "github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor"
	_ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

// quotaProxy is an HTTP proxy so tests exercise the same transport selection
// used by APICall while keeping provider traffic local and observable.
type quotaProxy struct {
	server  *httptest.Server
	count   atomic.Int64
	mu      sync.Mutex
	seen    []string
	status  int
	header  http.Header
	body    string
	gate    <-chan struct{}
	started chan<- struct{}
}

func newQuotaProxy(t *testing.T) *quotaProxy {
	t.Helper()
	p := &quotaProxy{status: http.StatusOK, body: `{"ok":true}`}
	p.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.count.Add(1)
		p.mu.Lock()
		p.seen = append(p.seen, r.Method+" "+r.URL.String()+" "+r.Header.Get("X-Test-Parameter"))
		status, header, body, gate, started := p.status, p.header.Clone(), p.body, p.gate, p.started
		p.mu.Unlock()
		if gate != nil {
			if started != nil {
				started <- struct{}{}
			}
			<-gate
		}
		for key, values := range header {
			for _, value := range values {
				w.Header().Add(key, value)
			}
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	// Route the provider's HTTPS hostnames to this local TLS server while
	// retaining the real APICall transport and URL classifier.
	originalTransport := http.DefaultTransport
	baseTransport, ok := originalTransport.(*http.Transport)
	if !ok {
		t.Fatalf("http.DefaultTransport type = %T, want *http.Transport", originalTransport)
	}
	localTransport := baseTransport.Clone()
	localTransport.TLSClientConfig = &tls.Config{
		RootCAs:    p.server.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs,
		ServerName: "example.com",
	}
	localTransport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		host, _, errSplit := net.SplitHostPort(address)
		if errSplit == nil {
			switch host {
			case "api.anthropic.com", "chatgpt.com", "api.x.ai", "cli-chat-proxy.grok.com", "daily-cloudcode-pa.googleapis.com", "daily-cloudcode-pa.sandbox.googleapis.com", "cloudcode-pa.googleapis.com", "example.invalid":
				address = p.server.Listener.Addr().String()
			}
		}
		return baseTransport.DialContext(ctx, network, address)
	}
	http.DefaultTransport = localTransport
	t.Cleanup(p.server.Close)
	t.Cleanup(func() { http.DefaultTransport = originalTransport })
	return p
}

func (p *quotaProxy) setResponse(status int, header http.Header, body string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.status, p.header, p.body = status, header, body
}

func (p *quotaProxy) setGate(gate <-chan struct{}) {
	p.mu.Lock()
	p.gate = gate
	p.mu.Unlock()
}

func quotaHandler(proxy *quotaProxy) *Handler {
	manager := coreauth.NewManager(nil, nil, nil)
	for _, fixture := range []struct {
		index    string
		provider string
	}{
		{index: "credential-a-claude", provider: "claude"},
		{index: "credential-b-claude", provider: "claude"},
		{index: "credential-a-codex", provider: "codex"},
		{index: "credential-a-xai", provider: "xai"},
		{index: "credential-a-antigravity", provider: "antigravity"},
	} {
		auth := &coreauth.Auth{ID: fixture.index, Index: fixture.index, Provider: fixture.provider, Metadata: map[string]any{"access_token": "test-token"}}
		if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
			panic(errRegister)
		}
	}
	return &Handler{cfg: &config.Config{SDKConfig: sdkconfig.SDKConfig{ProxyURL: ""}}, authManager: manager, quotaCache: newAPICallQuotaCache(time.Now)}
}

func quotaCall(t *testing.T, h *Handler, proxy *quotaProxy, authIndex, method, target, parameter, data string, forceRefresh ...bool) apiCallResponse {
	t.Helper()
	payload := map[string]any{
		"auth_index": authIndex,
		"method":     method,
		"url":        target,
		"proxy_url":  "",
		"header":     map[string]string{"X-Test-Parameter": parameter},
		"data":       data,
	}
	if len(forceRefresh) > 0 {
		payload["force_refresh"] = forceRefresh[0]
	}
	raw, errMarshal := json.Marshal(payload)
	if errMarshal != nil {
		t.Fatalf("marshal request: %v", errMarshal)
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v0/management/api-call", bytes.NewReader(raw))
	request.Header.Set("Content-Type", "application/json")
	c, _ := gin.CreateTestContext(recorder)
	c.Request = request
	h.APICall(c)
	if recorder.Code != http.StatusOK {
		t.Fatalf("APICall HTTP status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	var response apiCallResponse
	if errDecode := json.Unmarshal(recorder.Body.Bytes(), &response); errDecode != nil {
		t.Fatalf("decode APICall response: %v", errDecode)
	}
	return response
}

func TestAPICallQuotaRefreshSharesConcurrentClients(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	release := make(chan struct{})
	proxy.setGate(release)
	const callers = 12
	responses := make(chan apiCallResponse, callers)
	var wg sync.WaitGroup
	var releaseOnce sync.Once
	releaseGate := func() { releaseOnce.Do(func() { close(release) }) }
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			responses <- quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, "https://api.anthropic.com/api/oauth/usage", "same", "")
		}()
	}
	deadline := time.After(2 * time.Second)
	for {
		if proxy.count.Load() == 1 {
			break
		}
		select {
		case <-deadline:
			releaseGate()
			wg.Wait()
			t.Fatalf("provider call count = %d, want one in-flight call", proxy.count.Load())
		default:
			time.Sleep(time.Millisecond)
		}
	}
	releaseGate()
	wg.Wait()
	close(responses)
	for response := range responses {
		if response.StatusCode != http.StatusOK {
			t.Errorf("response status_code = %d, want 200", response.StatusCode)
		}
	}
	if got := proxy.count.Load(); got != 1 {
		t.Fatalf("provider call count = %d, want one", got)
	}
}

func TestAPICallQuotaRefreshCacheSeparatesCredentialsAndParameters(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	target := "https://api.anthropic.com/api/oauth/usage"
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "one", "")
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "one", "")
	quotaCall(t, h, proxy, "credential-b-claude", http.MethodGet, target, "one", "")
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target+"?window=other", "one", "")
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "two", "")
	if got := proxy.count.Load(); got != 4 {
		t.Fatalf("provider call count = %d, want four isolated cache keys", got)
	}
}

func TestAPICallQuotaRefreshDoesNotCacheMutations(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	target := "https://api.anthropic.com/api/oauth/usage"
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodPost, target, "same", `{"attempt":1}`)
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodPost, target, "same", `{"attempt":1}`)
	if got := proxy.count.Load(); got != 2 {
		t.Fatalf("provider call count = %d, want two uncached mutation calls", got)
	}
}

func TestAPICallCodexConsumeInvalidatesCredentialQuotaCache(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	usageURL := "https://chatgpt.com/backend-api/wham/usage"
	consumeURL := "https://chatgpt.com/backend-api/wham/rate-limit-reset-credits/consume"
	quotaCall(t, h, proxy, "credential-a-codex", http.MethodGet, usageURL, "same", "")
	quotaCall(t, h, proxy, "credential-a-codex", http.MethodGet, usageURL, "same", "")
	quotaCall(t, h, proxy, "credential-a-codex", http.MethodPost, consumeURL, "same", `{"model":"gpt-5"}`)
	quotaCall(t, h, proxy, "credential-a-codex", http.MethodGet, usageURL, "same", "")
	if got := proxy.count.Load(); got != 3 {
		t.Fatalf("provider call count = %d, want initial usage, consume, and fresh post-consume usage", got)
	}
}

func TestAPICallCodexConsumeClearsCredentialCooldown(t *testing.T) {
	proxy := newQuotaProxy(t)
	manager := coreauth.NewManager(nil, nil, nil)
	next := time.Now().Add(time.Hour)
	auth := &coreauth.Auth{
		ID: "credential-a-codex", Index: "credential-a-codex", Provider: "codex",
		Status: coreauth.StatusError, Unavailable: true, NextRetryAfter: next,
		Quota: coreauth.QuotaState{Exceeded: true, Reason: "quota", NextRecoverAt: next},
		ModelStates: map[string]*coreauth.ModelState{
			"gpt-5-codex-reset":   {Status: coreauth.StatusError, Unavailable: true, NextRetryAfter: next, Quota: coreauth.QuotaState{Exceeded: true, Reason: "quota", NextRecoverAt: next}},
			"gpt-5.3-codex-spark": {Status: coreauth.StatusError, Unavailable: true, NextRetryAfter: next, Quota: coreauth.QuotaState{Exceeded: true, Reason: "quota", NextRecoverAt: next}},
		},
	}
	model := "gpt-5-codex-reset"
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: model}, {ID: "gpt-5.3-codex-spark"}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })
	if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}
	registry.GetGlobalRegistry().SetModelQuotaExceeded(auth.ID, model)
	registry.GetGlobalRegistry().SetModelQuotaExceeded(auth.ID, "gpt-5.3-codex-spark")
	if got := registry.GetGlobalRegistry().GetModelCount(model); got != 0 {
		t.Fatalf("registry model count before successful consume = %d, want 0", got)
	}
	h := &Handler{cfg: &config.Config{SDKConfig: sdkconfig.SDKConfig{ProxyURL: ""}}, authManager: manager, quotaCache: newAPICallQuotaCache(time.Now)}
	consumeURL := "https://chatgpt.com/backend-api/wham/rate-limit-reset-credits/consume"
	quotaCall(t, h, proxy, auth.Index, http.MethodPost, consumeURL, "same", `{"model":"gpt-5"}`)

	updated, ok := manager.GetByID(auth.ID)
	if !ok || updated == nil {
		t.Fatal("auth missing after Codex reset-credit consume")
	}
	if updated.Unavailable || !updated.NextRetryAfter.IsZero() || !updated.Quota.Exceeded || updated.Status != coreauth.StatusError {
		t.Fatalf("auth availability after successful consume = unavailable %v retry %v quota %+v status %q", updated.Unavailable, updated.NextRetryAfter, updated.Quota, updated.Status)
	}
	if updated.ModelStates[model].Quota.Exceeded || !updated.ModelStates["gpt-5.3-codex-spark"].Quota.Exceeded {
		t.Fatalf("model quota after consume = standard %+v Spark %+v", updated.ModelStates[model].Quota, updated.ModelStates["gpt-5.3-codex-spark"].Quota)
	}
	if got := registry.GetGlobalRegistry().GetModelCount(model); got != 1 {
		t.Fatalf("registry model count after successful consume = %d, want 1", got)
	}
	if got := registry.GetGlobalRegistry().GetModelCount("gpt-5.3-codex-spark"); got != 0 {
		t.Fatalf("Spark registry model count after consume = %d, want 0", got)
	}
}

func TestAPICallCodexUsageForceRefreshClearsCooldownOnlyFromHealthyStandardAllowance(t *testing.T) {
	proxy := newQuotaProxy(t)
	manager := coreauth.NewManager(nil, nil, nil)
	next := time.Now().Add(time.Hour)
	auth := &coreauth.Auth{
		ID: "credential-a-codex", Index: "credential-a-codex", Provider: "codex",
		Status: coreauth.StatusError, Unavailable: true, NextRetryAfter: next,
		Quota: coreauth.QuotaState{Exceeded: true, Reason: "quota", NextRecoverAt: next},
		ModelStates: map[string]*coreauth.ModelState{
			"gpt-5.5":             {Status: coreauth.StatusError, Unavailable: true, NextRetryAfter: next, Quota: coreauth.QuotaState{Exceeded: true, Reason: "quota", NextRecoverAt: next}},
			"gpt-5.3-codex-spark": {Status: coreauth.StatusError, Unavailable: true, NextRetryAfter: next, Quota: coreauth.QuotaState{Exceeded: true, Reason: "quota", NextRecoverAt: next}},
		},
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "gpt-5.5"}, {ID: "gpt-5.3-codex-spark"}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })
	registry.GetGlobalRegistry().SetModelQuotaExceeded(auth.ID, "gpt-5.5")
	registry.GetGlobalRegistry().SetModelQuotaExceeded(auth.ID, "gpt-5.3-codex-spark")
	if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}
	h := &Handler{cfg: &config.Config{SDKConfig: sdkconfig.SDKConfig{ProxyURL: ""}}, authManager: manager, quotaCache: newAPICallQuotaCache(time.Now)}
	usageURL := "https://chatgpt.com/backend-api/wham/usage"
	proxy.setResponse(http.StatusOK, nil, `{"rate_limit":{"allowed":false,"primary_window":{"used_percent":100}}}`)
	quotaCall(t, h, proxy, auth.Index, http.MethodGet, usageURL, "same", "")
	forceRefresh := func() {
		t.Helper()
		index := auth.Index
		call := apiCallRequest{
			AuthIndexSnake: &index, Method: http.MethodGet, URL: usageURL,
			Header: map[string]string{"X-Test-Parameter": "same"}, ForceRefresh: true,
		}
		raw, errMarshal := json.Marshal(call)
		if errMarshal != nil {
			t.Fatalf("marshal force refresh request: %v", errMarshal)
		}
		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = httptest.NewRequest(http.MethodPost, "/v0/management/api-call", bytes.NewReader(raw))
		h.APICall(ctx)
	}

	proxy.setResponse(http.StatusOK, nil, `{"rate_limit":{"allowed":true,"primary_window":{"used_percent":20}},"additional_rate_limits":[{"limit_name":"gpt-5.3-codex-spark","rate_limit":{"allowed":false,"primary_window":{"used_percent":100}}}]}`)
	forceRefresh()
	updated, ok := manager.GetByID(auth.ID)
	if !ok || updated == nil || updated.Unavailable || !updated.Quota.Exceeded {
		t.Fatalf("Codex cooldown after mixed family report = %#v, want retained", updated)
	}
	if state := updated.ModelStates["gpt-5.3-codex-spark"]; state == nil || !state.Quota.Exceeded {
		t.Fatalf("Spark cooldown after mixed family report = %#v, want retained", state)
	}
	if state := updated.ModelStates["gpt-5.5"]; state == nil || state.Quota.Exceeded {
		t.Fatalf("standard cooldown after mixed family report = %#v, want cleared", state)
	}
	if got := registry.GetGlobalRegistry().GetModelCount("gpt-5.5"); got != 1 {
		t.Fatalf("standard registry model count = %d, want 1", got)
	}
	if got := registry.GetGlobalRegistry().GetModelCount("gpt-5.3-codex-spark"); got != 0 {
		t.Fatalf("Spark registry model count = %d, want 0", got)
	}

	// A later healthy Spark allowance clears Spark independently.
	proxy.setResponse(http.StatusOK, nil, `{"rate_limit":{"allowed":true,"primary_window":{"used_percent":20},"secondary_window":{"used_percent":40}},"code_review_rate_limit":{"allowed":true,"primary_window":{"used_percent":10}},"additional_rate_limits":[{"limit_name":"gpt-5.3-codex-spark","rate_limit":{"allowed":true,"primary_window":{"used_percent":5}}}]}`)
	forceRefresh()

	updated, ok = manager.GetByID(auth.ID)
	if !ok || updated == nil {
		t.Fatal("auth missing after forced usage refresh")
	}
	if updated.Unavailable || !updated.NextRetryAfter.IsZero() || updated.Quota.Exceeded || updated.Status != coreauth.StatusActive {
		t.Fatalf("auth availability after healthy forced refresh = unavailable %v retry %v quota %+v status %q", updated.Unavailable, updated.NextRetryAfter, updated.Quota, updated.Status)
	}
	if state := updated.ModelStates["gpt-5.3-codex-spark"]; state == nil || state.Quota.Exceeded {
		t.Fatalf("Spark cooldown after healthy Spark report = %#v, want cleared", state)
	}
	if got := proxy.count.Load(); got != 3 {
		t.Fatalf("provider call count = %d, want initial request and two forced refreshes", got)
	}
}

func TestAPICallCodexCachedUsageDoesNotClearNewCooldown(t *testing.T) {
	proxy := newQuotaProxy(t)
	manager := coreauth.NewManager(nil, nil, nil)
	auth := &coreauth.Auth{ID: "codex-cached-usage", Index: "codex-cached-usage", Provider: "codex", Status: coreauth.StatusActive}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "gpt-5.5"}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })
	if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}
	h := &Handler{cfg: &config.Config{SDKConfig: sdkconfig.SDKConfig{ProxyURL: ""}}, authManager: manager, quotaCache: newAPICallQuotaCache(time.Now)}
	proxy.setResponse(http.StatusOK, nil, `{"rate_limit":{"allowed":true,"primary_window":{"used_percent":20}}}`)
	usageURL := "https://chatgpt.com/backend-api/wham/usage"
	quotaCall(t, h, proxy, auth.Index, http.MethodGet, usageURL, "same", "")
	if _, errReport := manager.ApplyProviderQuotaReport(context.Background(), auth.ID, true, time.Now().Add(time.Hour)); errReport != nil {
		t.Fatalf("mark quota exhausted: %v", errReport)
	}
	quotaCall(t, h, proxy, auth.Index, http.MethodGet, usageURL, "same", "")
	updated, _ := manager.GetByID(auth.ID)
	if updated == nil || !updated.Quota.Exceeded {
		t.Fatalf("quota after cached healthy replay = %#v, want exhausted", updated)
	}
	if got := proxy.count.Load(); got != 1 {
		t.Fatalf("provider call count = %d, want cached replay", got)
	}
}

func TestAPICallCodexUsageCacheExpiryReconcilesCooldown(t *testing.T) {
	proxy := newQuotaProxy(t)
	manager := coreauth.NewManager(nil, nil, nil)
	auth := &coreauth.Auth{ID: "codex-cache-expiry", Index: "codex-cache-expiry", Provider: "codex", Status: coreauth.StatusActive}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "gpt-5.5"}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })
	if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}
	now := time.Now()
	h := &Handler{
		cfg:         &config.Config{SDKConfig: sdkconfig.SDKConfig{ProxyURL: ""}},
		authManager: manager,
		quotaCache:  newAPICallQuotaCache(func() time.Time { return now }),
	}
	usageURL := "https://chatgpt.com/backend-api/wham/usage"
	proxy.setResponse(http.StatusOK, nil, `{"rate_limit":{"allowed":false,"primary_window":{"used_percent":100}}}`)
	quotaCall(t, h, proxy, auth.Index, http.MethodGet, usageURL, "same", "")
	if _, errReport := manager.ApplyProviderQuotaReport(context.Background(), auth.ID, true, now.Add(time.Hour)); errReport != nil {
		t.Fatalf("mark quota exhausted: %v", errReport)
	}

	// The cached response is still the old exhausted observation. It must not
	// clear the cooldown before CPA contacts the provider again.
	proxy.setResponse(http.StatusOK, nil, `{"rate_limit":{"allowed":true,"primary_window":{"used_percent":20}}}`)
	quotaCall(t, h, proxy, auth.Index, http.MethodGet, usageURL, "same", "")
	updated, _ := manager.GetByID(auth.ID)
	if updated == nil || !updated.Quota.Exceeded {
		t.Fatalf("quota after cached replay = %#v, want exhausted", updated)
	}
	if got := proxy.count.Load(); got != 1 {
		t.Fatalf("provider call count before cache expiry = %d, want 1", got)
	}

	now = now.Add(quotaResultCacheTTL + time.Second)
	quotaCall(t, h, proxy, auth.Index, http.MethodGet, usageURL, "same", "")
	updated, _ = manager.GetByID(auth.ID)
	if updated == nil || updated.Quota.Exceeded || updated.Unavailable || !updated.NextRetryAfter.IsZero() {
		t.Fatalf("quota after fresh healthy response = %#v, want cleared", updated)
	}
	if got := proxy.count.Load(); got != 2 {
		t.Fatalf("provider call count after cache expiry = %d, want 2", got)
	}
}

func TestAPICallClaudeUsageForceRefreshScopesFableCooldown(t *testing.T) {
	proxy := newQuotaProxy(t)
	manager := coreauth.NewManager(nil, nil, nil)
	next := time.Now().Add(time.Hour)
	auth := &coreauth.Auth{
		ID: "claude-usage-refresh", Index: "claude-usage-refresh", Provider: "claude",
		Status: coreauth.StatusError, Unavailable: true, NextRetryAfter: next,
		Quota: coreauth.QuotaState{Exceeded: true, Reason: "credential_quota", NextRecoverAt: next},
		ModelStates: map[string]*coreauth.ModelState{
			"claude-fable-5-1":  {Status: coreauth.StatusError, Unavailable: true, NextRetryAfter: next, Quota: coreauth.QuotaState{Exceeded: true, Reason: "quota", NextRecoverAt: next}},
			"claude-sonnet-4-5": {Status: coreauth.StatusError, Unavailable: true, NextRetryAfter: next, Quota: coreauth.QuotaState{Exceeded: true, Reason: "quota", NextRecoverAt: next}},
		},
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "claude-fable-5-1"}, {ID: "claude-sonnet-4-5"}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })
	if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}
	h := &Handler{cfg: &config.Config{SDKConfig: sdkconfig.SDKConfig{ProxyURL: ""}}, authManager: manager, quotaCache: newAPICallQuotaCache(time.Now)}
	usageURL := "https://api.anthropic.com/api/oauth/usage"
	index := auth.Index
	forceRefresh := func() {
		t.Helper()
		call := apiCallRequest{AuthIndexSnake: &index, Method: http.MethodGet, URL: usageURL, ForceRefresh: true}
		raw, errMarshal := json.Marshal(call)
		if errMarshal != nil {
			t.Fatalf("marshal force refresh request: %v", errMarshal)
		}
		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = httptest.NewRequest(http.MethodPost, "/v0/management/api-call", bytes.NewReader(raw))
		h.APICall(ctx)
	}

	proxy.setResponse(http.StatusOK, nil, fmt.Sprintf(`{"five_hour":{"utilization":25,"resets_at":%q},"seven_day":{"utilization":35,"resets_at":%q},"limits":[{"kind":"weekly_scoped","percent":100,"resets_at":%q,"is_active":true,"scope":{"model":{"display_name":"Fable"}}}]}`, next.Format(time.RFC3339), next.Format(time.RFC3339), next.Format(time.RFC3339)))
	forceRefresh()
	updated, ok := manager.GetByID(auth.ID)
	if !ok || updated == nil {
		t.Fatal("auth missing after Claude usage refresh")
	}
	if updated.Quota.Reason == "credential_quota" || updated.Unavailable || !updated.NextRetryAfter.IsZero() {
		t.Fatalf("credential cooldown after Claude usage refresh = quota %+v unavailable %v retry %v", updated.Quota, updated.Unavailable, updated.NextRetryAfter)
	}
	if state := updated.ModelStates["claude-fable-5-1"]; state == nil || !state.Quota.Exceeded {
		t.Fatalf("Fable cooldown after Claude usage refresh = %#v, want retained", state)
	}
	if state := updated.ModelStates["claude-sonnet-4-5"]; state == nil || state.Quota.Exceeded || state.Unavailable {
		t.Fatalf("Sonnet cooldown after Claude usage refresh = %#v, want cleared", state)
	}
}

func TestAPICallCodexConsumeKeepsActiveProviderBackoff(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	usageURL := "https://chatgpt.com/backend-api/wham/usage"
	consumeURL := "https://chatgpt.com/backend-api/wham/rate-limit-reset-credits/consume"
	proxy.setResponse(http.StatusTooManyRequests, http.Header{"Retry-After": []string{"120"}}, `{"error":"slow down"}`)
	quotaCall(t, h, proxy, "credential-a-codex", http.MethodGet, usageURL, "same", "")
	proxy.setResponse(http.StatusOK, nil, `{"ok":"consumed"}`)
	quotaCall(t, h, proxy, "credential-a-codex", http.MethodPost, consumeURL, "same", `{"model":"gpt-5"}`)
	quotaCall(t, h, proxy, "credential-a-codex", http.MethodGet, usageURL, "same", "")
	if got := proxy.count.Load(); got != 2 {
		t.Fatalf("provider call count after consume = %d, want two; successful consume must preserve active 429 backoff", got)
	}
}

func TestAPICallQuotaRefresh429BackoffPreventsFurtherProviderCalls(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	proxy.setResponse(http.StatusTooManyRequests, http.Header{"Retry-After": []string{"120"}}, `{"error":"slow down"}`)
	target := "https://api.anthropic.com/api/oauth/usage"
	first := quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "same", "")
	second := quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "same", "")
	if first.StatusCode != http.StatusTooManyRequests || second.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("statuses = %d, %d, want both 429", first.StatusCode, second.StatusCode)
	}
	if got := proxy.count.Load(); got != 1 {
		t.Fatalf("provider call count = %d, want one while retry-after is active", got)
	}
}

func TestAPICallQuotaRefresh429ElapsedRetryAfterUsesFallback(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	for _, retryAfter := range []string{"0", now.Format(http.TimeFormat), now.Add(-time.Minute).Format(http.TimeFormat)} {
		t.Run(retryAfter, func(t *testing.T) {
			proxy := newQuotaProxy(t)
			h := quotaHandler(proxy)
			clock := now
			h.quotaCache = newAPICallQuotaCache(func() time.Time { return clock })
			proxy.setResponse(http.StatusTooManyRequests, http.Header{"Retry-After": {retryAfter}}, `{"error":"slow down"}`)
			quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, claudeUsageQuotaURL, "same", "")
			clock = clock.Add(quota429FallbackTTL - time.Second)
			cached := quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, claudeUsageQuotaURL, "same", "", true)
			if got := proxy.count.Load(); got != 1 {
				t.Fatalf("provider calls during fallback = %d, want one even for forced refresh", got)
			}
			if got := cached.Header["Retry-After"]; len(got) != 1 || got[0] != "1" {
				t.Fatalf("cached Retry-After = %v, want one second remaining", got)
			}
			clock = clock.Add(time.Second)
			quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, claudeUsageQuotaURL, "same", "")
			if got := proxy.count.Load(); got != 2 {
				t.Fatalf("provider calls after fallback = %d, want two", got)
			}
		})
	}
}

func TestAPICallClaudeResetGrantReadsShareCacheAndAllowFreshPreflight(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	proxy.setResponse(http.StatusOK, nil, `{"cedar_ember":{"eligible":true,"grants":[]}}`)
	first := quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, claudeResetGrantsQuotaURL, "same", "")
	proxy.setResponse(http.StatusOK, nil, `{"cedar_ember":{"eligible":false,"grants":[]}}`)
	cached := quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, claudeResetGrantsQuotaURL, "same", "")
	if cached.Body != first.Body || proxy.count.Load() != 1 {
		t.Fatalf("routine grant reads did not share the cached response: calls=%d", proxy.count.Load())
	}
	fresh := quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, claudeResetGrantsQuotaURL, "same", "", true)
	if fresh.Body == first.Body || proxy.count.Load() != 2 {
		t.Fatalf("forced preflight did not fetch fresh grants: calls=%d", proxy.count.Load())
	}
}

func TestAPICallClaudeResetGrantReadsShareUsageBackoff(t *testing.T) {
	for _, firstURL := range []string{claudeUsageQuotaURL, claudeResetGrantsQuotaURL} {
		t.Run(firstURL, func(t *testing.T) {
			proxy := newQuotaProxy(t)
			h := quotaHandler(proxy)
			proxy.setResponse(http.StatusTooManyRequests, http.Header{"Retry-After": {"180"}}, `{"error":"slow down"}`)
			quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, firstURL, "same", "")
			for _, target := range []string{claudeUsageQuotaURL, claudeResetGrantsQuotaURL} {
				response := quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "same", "", true)
				if response.StatusCode != http.StatusTooManyRequests {
					t.Fatalf("status = %d, want cached 429", response.StatusCode)
				}
			}
			if got := proxy.count.Load(); got != 1 {
				t.Fatalf("provider calls during shared cooldown = %d, want one", got)
			}
		})
	}
}

func TestAPICallClaudeResetInvalidatesQuotaAndGrantReads(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	proxy.setResponse(http.StatusOK, nil, `{"cedar_ember":{"grants":[{"id":"selected","clears":["five_hour","seven_day"]}]}}`)
	for _, target := range []string{claudeUsageQuotaURL, claudeResetGrantsQuotaURL} {
		quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "same", "")
	}
	proxy.setResponse(http.StatusOK, nil, `{"result":"reset"}`)
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodPost, "https://api.anthropic.com/api/organizations/11111111-2222-3333-4444-555555555555/reset_rate_limits", "same", `{"program":"cedar_ember","grant_id":"selected","request_id":"reset-cache"}`)
	proxy.setResponse(http.StatusOK, nil, `{"fresh":true}`)
	for _, target := range []string{claudeUsageQuotaURL, claudeResetGrantsQuotaURL} {
		response := quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "same", "")
		if response.Body != `{"fresh":true}` {
			t.Fatalf("response after reset = %s, want fresh quota and grants", response.Body)
		}
	}
	if got := proxy.count.Load(); got != 5 {
		t.Fatalf("provider calls = %d, want two reads, one reset, two fresh reads", got)
	}
}

func TestAPICallManualResetImmediatelyRecoversCredentialQuota(t *testing.T) {
	for _, test := range []struct {
		provider string
		model    string
		target   string
		data     string
	}{
		{"claude", "claude-sonnet-4-5", "https://api.anthropic.com/api/organizations/11111111-2222-3333-4444-555555555555/reset_rate_limits", `{"program":"cedar_ember","grant_id":"selected","request_id":"manual-reset"}`},
		{"codex", "gpt-5.5", codexConsumeURL, `{}`},
	} {
		t.Run(test.provider, func(t *testing.T) {
			proxy := newQuotaProxy(t)
			h := quotaHandler(proxy)
			var inferenceCalls atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				inferenceCalls.Add(1)
				if test.provider == "claude" {
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"id":"msg_reset","type":"message","role":"assistant","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`))
				} else {
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = w.Write([]byte("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_reset\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n"))
				}
			}))
			t.Cleanup(upstream.Close)
			if test.provider == "claude" {
				h.authManager.RegisterExecutor(runtimeexecutor.NewClaudeExecutor(h.cfg))
			} else {
				h.authManager.RegisterExecutor(runtimeexecutor.NewCodexExecutor(h.cfg))
			}
			authID := "credential-a-" + test.provider
			barID := "weekly"
			if test.provider == "claude" {
				barID = "seven-day"
			}
			auth, _ := h.authManager.GetByID(authID)
			auth.Attributes = map[string]string{coreauth.AttributeQuotaReserve: fmt.Sprintf(`{%q:30}`, barID), "base_url": upstream.URL, "api_key": "test-key"}
			if _, errUpdate := h.authManager.Update(context.Background(), auth); errUpdate != nil {
				t.Fatal(errUpdate)
			}
			if test.provider == "claude" {
				proxy.setResponse(http.StatusOK, nil, `{"cedar_ember":{"grants":[{"id":"selected","clears":["five_hour","seven_day"]}]}}`)
				quotaCall(t, h, proxy, authID, http.MethodGet, claudeResetGrantsQuotaURL, "same", "", true)
			}
			h.authManager.ApplyQuotaReserveBars(auth, []coreauth.QuotaReserveBar{{ID: barID, RemainingPercent: 0, ResetAt: time.Now().Add(time.Hour)}})
			registry.GetGlobalRegistry().RegisterClient(authID, test.provider, []*registry.ModelInfo{{ID: test.model}})
			t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(authID) })
			current, _ := h.authManager.GetByID(authID)
			h.authManager.MarkResult(context.Background(), coreauth.Result{AuthID: authID, Provider: test.provider, Model: test.model, CredentialVersion: current.CredentialVersion, CredentialScope: true, Error: &coreauth.Error{HTTPStatus: 429, Code: "credential_quota", Message: "quota exhausted"}})
			before, _ := h.authManager.GetByID(authID)
			if !before.Quota.Exceeded || before.Quota.Reason != "credential_quota" {
				t.Fatalf("expected credential quota before reset, got %+v", before.Quota)
			}
			proxy.setResponse(http.StatusOK, nil, `{"result":"reset"}`)
			quotaCall(t, h, proxy, authID, http.MethodPost, test.target, "same", test.data)
			after, _ := h.authManager.GetByID(authID)
			if after.Quota.Exceeded || after.Unavailable || !after.NextRetryAfter.IsZero() || after.Status != coreauth.StatusActive {
				t.Fatalf("credential still blocked after successful reset: quota %+v unavailable %v retry %v status %s", after.Quota, after.Unavailable, after.NextRetryAfter, after.Status)
			}
			if got := registry.GetGlobalRegistry().GetModelCount(test.model); got != 1 {
				t.Fatalf("registry availability after reset = %d, want 1", got)
			}
			payload := []byte(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, test.model))
			format := sdktranslator.FormatClaude
			if test.provider == "codex" {
				payload = []byte(fmt.Sprintf(`{"model":%q,"input":"hi"}`, test.model))
				format = sdktranslator.FormatOpenAIResponse
			}
			if _, errExecute := h.authManager.Execute(context.Background(), []string{test.provider}, cliproxyexecutor.Request{Model: test.model, Payload: payload}, cliproxyexecutor.Options{SourceFormat: format}); errExecute != nil {
				t.Fatalf("request immediately after reset: %v", errExecute)
			}
			if inferenceCalls.Load() != 1 {
				t.Fatalf("inference upstream calls %d, want one immediate request", inferenceCalls.Load())
			}
		})
	}
}

func TestAPICallClaudeResetRefusalKeepsCooldown(t *testing.T) {
	for _, result := range []string{"cooldown", "ineligible", "unavailable", "unknown"} {
		t.Run(result, func(t *testing.T) {
			proxy := newQuotaProxy(t)
			h := quotaHandler(proxy)
			const authID = "credential-a-claude"
			if _, errApply := h.authManager.ApplyProviderQuotaReport(context.Background(), authID, true, time.Now().Add(time.Hour)); errApply != nil {
				t.Fatal(errApply)
			}
			proxy.setResponse(http.StatusOK, nil, fmt.Sprintf(`{"result":%q}`, result))
			quotaCall(t, h, proxy, authID, http.MethodPost, "https://api.anthropic.com/api/organizations/test/reset_rate_limits", "", `{}`)
			auth, _ := h.authManager.GetByID(authID)
			if !auth.Quota.Exceeded || !auth.Unavailable {
				t.Fatal("refused reset cleared cooldown")
			}
		})
	}
}

func TestAPICallClaudeNotLimitedRecoversCredential(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	const authID = "credential-a-claude"
	proxy.setResponse(http.StatusOK, nil, `{"cedar_ember":{"grants":[{"id":"selected","clears":["five_hour","seven_day"]}]}}`)
	quotaCall(t, h, proxy, authID, http.MethodGet, claudeResetGrantsQuotaURL, "", "", true)
	if _, errApply := h.authManager.ApplyProviderQuotaReport(context.Background(), authID, true, time.Now().Add(time.Hour)); errApply != nil {
		t.Fatal(errApply)
	}
	proxy.setResponse(http.StatusOK, nil, `{"result":"not_limited"}`)
	quotaCall(t, h, proxy, authID, http.MethodPost, "https://api.anthropic.com/api/organizations/test/reset_rate_limits", "", `{"program":"cedar_ember","grant_id":"selected","request_id":"not-limited"}`)
	auth, _ := h.authManager.GetByID(authID)
	if auth.Quota.Exceeded || auth.Unavailable || auth.Status != coreauth.StatusActive {
		t.Fatal("upstream not_limited left credential blocked")
	}
}

func TestAPICallQuotaRefresh429BackoffDoesNotBlockOtherCredentials(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	proxy.setResponse(http.StatusTooManyRequests, http.Header{"Retry-After": []string{"120"}}, `{"error":"slow down"}`)
	target := "https://api.anthropic.com/api/oauth/usage"
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "same", "")
	quotaCall(t, h, proxy, "credential-b-claude", http.MethodGet, target, "same", "")
	if got := proxy.count.Load(); got != 2 {
		t.Fatalf("provider call count = %d, want each credential to have an independent backoff", got)
	}
}

func TestAPICallReserveEditPreservesProviderBackoff(t *testing.T) {
	for _, attribute := range []string{coreauth.AttributeQuotaReserve, coreauth.AttributeQuotaReserveBypassKeys} {
		t.Run(attribute, func(t *testing.T) {
			proxy := newQuotaProxy(t)
			h := quotaHandler(proxy)
			const authID = "credential-a-claude"
			proxy.setResponse(http.StatusTooManyRequests, http.Header{"Retry-After": []string{"120"}}, `{"error":"slow down"}`)
			quotaCall(t, h, proxy, authID, http.MethodGet, claudeUsageQuotaURL, "same", "")
			auth, _ := h.authManager.GetByID(authID)
			if auth.Attributes == nil {
				auth.Attributes = make(map[string]string)
			}
			if attribute == coreauth.AttributeQuotaReserve {
				auth.Attributes[attribute] = `{"seven-day":20}`
			} else {
				auth.Attributes[attribute] = `["` + strings.Repeat("ab", 32) + `"]`
			}
			if _, errUpdate := h.authManager.Update(context.Background(), auth); errUpdate != nil {
				t.Fatal(errUpdate)
			}
			response := quotaCall(t, h, proxy, authID, http.MethodGet, claudeUsageQuotaURL, "same", "")
			if response.StatusCode != http.StatusTooManyRequests || proxy.count.Load() != 1 {
				t.Fatalf("reserve edit bypassed provider backoff: status=%d calls=%d", response.StatusCode, proxy.count.Load())
			}
		})
	}
}

func TestAPICallQuotaRefresh429BackoffIsSharedAcrossCredentialEndpoints(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	proxy.setResponse(http.StatusTooManyRequests, http.Header{"Retry-After": []string{"180"}}, `{"error":"slow down"}`)
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, "https://api.anthropic.com/api/oauth/usage", "same", "")
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, "https://api.anthropic.com/api/oauth/profile", "same", "")
	if got := proxy.count.Load(); got != 1 {
		t.Fatalf("provider call count = %d, want endpoint sibling blocked by credential/provider backoff", got)
	}
}

func TestAPICallQuotaRefresh429BackoffIsSharedAcrossAntigravityFallbackHosts(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	proxy.setResponse(http.StatusTooManyRequests, http.Header{"Retry-After": []string{"120"}}, `{"error":"slow down"}`)
	body := `{"project":"test"}`
	quotaCall(t, h, proxy, "credential-a-antigravity", http.MethodPost, "https://daily-cloudcode-pa.googleapis.com/v1internal:retrieveUserQuotaSummary", "same", body)
	quotaCall(t, h, proxy, "credential-a-antigravity", http.MethodPost, "https://cloudcode-pa.googleapis.com/v1internal:retrieveUserQuotaSummary", "same", body)
	if got := proxy.count.Load(); got != 1 {
		t.Fatalf("provider call count = %d, want fallback host blocked by shared provider backoff", got)
	}
}

func TestAPICallQuotaRefresh401DoesNotCreateManagementBan(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	h.localPassword = "management-secret"
	h.envSecret = h.localPassword
	h.allowRemoteOverride = true
	proxy.setResponse(http.StatusUnauthorized, nil, `{"error":"expired oauth"}`)
	for i := 0; i < 10; i++ {
		response := quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, "https://api.anthropic.com/api/oauth/usage", strconv.Itoa(i), "")
		if response.StatusCode != http.StatusUnauthorized {
			t.Fatalf("call %d status_code = %d, want 401", i, response.StatusCode)
		}
	}
	if allowed, status, message := h.AuthenticateManagementKey("127.0.0.1", true, "management-secret"); !allowed || status != 0 || message != "" {
		t.Fatalf("provider failures affected management authentication: allowed=%v status=%d message=%q", allowed, status, message)
	}
}

func TestAPICallQuotaRefreshResponseCooldownIsThreeMinutes(t *testing.T) {
	proxy := newQuotaProxy(t)
	now := time.Unix(1000, 0)
	h := quotaHandler(proxy)
	h.quotaCache = newAPICallQuotaCache(func() time.Time { return now })
	target := codexUsageQuotaURL
	quotaCall(t, h, proxy, "credential-a-codex", http.MethodGet, target, "same", "")
	now = now.Add(3*time.Minute - time.Second)
	quotaCall(t, h, proxy, "credential-a-codex", http.MethodGet, target, "same", "")
	if got := proxy.count.Load(); got != 1 {
		t.Fatalf("provider call count at 2m59s = %d, want one cached result", got)
	}
	now = now.Add(time.Second)
	quotaCall(t, h, proxy, "credential-a-codex", http.MethodGet, target, "same", "")
	if got := proxy.count.Load(); got != 2 {
		t.Fatalf("provider call count at exactly three minutes = %d, want two", got)
	}
}

func TestAPICallXaiPaidHealthChatMutationIsCachedOnlyForHealthEndpoint(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	target := "https://api.x.ai/v1/chat/completions"
	data := `{"model":"grok-4.5","messages":[{"role":"user","content":"ping"}],"max_tokens":1,"stream":false}`
	quotaCall(t, h, proxy, "credential-a-xai", http.MethodPost, target, "health", data)
	quotaCall(t, h, proxy, "credential-a-xai", http.MethodPost, target, "health", data)
	quotaCall(t, h, proxy, "credential-a-xai", http.MethodPost, target, "chat", `{"model":"grok-4.5","messages":[{"role":"user","content":"real request"}]}`)
	if got := proxy.count.Load(); got != 2 {
		t.Fatalf("provider call count = %d, want paid-health ping cached and ordinary chat uncached", got)
	}
}

func TestAPICallQuotaRefresh429RetryAfterDateDoesNotUseNormalCooldown(t *testing.T) {
	proxy := newQuotaProxy(t)
	now := time.Unix(1000, 0).UTC()
	h := quotaHandler(proxy)
	h.quotaCache = newAPICallQuotaCache(func() time.Time { return now })
	retryAt := now.Add(10 * time.Second).Format(http.TimeFormat)
	proxy.setResponse(http.StatusTooManyRequests, http.Header{"Retry-After": []string{retryAt}}, `{"error":"slow down"}`)
	target := "https://api.anthropic.com/api/oauth/usage"
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "same", "")
	now = now.Add(20 * time.Second)
	proxy.setResponse(http.StatusOK, nil, `{"ok":"fresh"}`)
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "same", "")
	if got := proxy.count.Load(); got != 2 {
		t.Fatalf("provider call count after Retry-After date = %d, want two", got)
	}
}

func TestAPICallQuotaRefreshShortRetryAfterExpiresBeforeNormalResultCooldown(t *testing.T) {
	proxy := newQuotaProxy(t)
	now := time.Unix(1000, 0).UTC()
	h := quotaHandler(proxy)
	h.quotaCache = newAPICallQuotaCache(func() time.Time { return now })
	proxy.setResponse(http.StatusTooManyRequests, http.Header{"Retry-After": []string{"10"}}, `{"error":"slow down"}`)
	target := "https://api.anthropic.com/api/oauth/usage"
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "same", "")
	now = now.Add(9 * time.Second)
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "same", "")
	now = now.Add(2 * time.Second)
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "same", "")
	if got := proxy.count.Load(); got != 2 {
		t.Fatalf("provider call count after short Retry-After = %d, want two; 429 must not extend to the result TTL", got)
	}
}

func TestAPICallQuotaRefresh429InvalidRetryAfterFallsBackToThreeMinutes(t *testing.T) {
	proxy := newQuotaProxy(t)
	now := time.Unix(1000, 0).UTC()
	h := quotaHandler(proxy)
	h.quotaCache = newAPICallQuotaCache(func() time.Time { return now })
	proxy.setResponse(http.StatusTooManyRequests, http.Header{"Retry-After": []string{"nonsense"}}, `{"error":"slow down"}`)
	target := "https://api.anthropic.com/api/oauth/usage"
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "same", "")
	now = now.Add(3*time.Minute - time.Nanosecond)
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "same", "")
	if got := proxy.count.Load(); got != 1 {
		t.Fatalf("provider call count before fallback expiry = %d, want one", got)
	}
	now = now.Add(time.Nanosecond)
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "same", "")
	if got := proxy.count.Load(); got != 2 {
		t.Fatalf("provider call count at fallback expiry = %d, want two", got)
	}
}

func TestAPICallQuotaRefresh429AbsentRetryAfterFallsBackToThreeMinutes(t *testing.T) {
	proxy := newQuotaProxy(t)
	now := time.Unix(1000, 0).UTC()
	h := quotaHandler(proxy)
	h.quotaCache = newAPICallQuotaCache(func() time.Time { return now })
	proxy.setResponse(http.StatusTooManyRequests, nil, `{"error":"slow down"}`)
	target := "https://api.anthropic.com/api/oauth/usage"
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "same", "")
	now = now.Add(3 * time.Minute)
	quotaCall(t, h, proxy, "credential-a-claude", http.MethodGet, target, "same", "")
	if got := proxy.count.Load(); got != 2 {
		t.Fatalf("provider call count at fallback expiry = %d, want two", got)
	}
}

func TestAPICallQuotaRefreshCanceledCallerDoesNotStrandFlight(t *testing.T) {
	cache := newAPICallQuotaCache(time.Now)
	key := quotaCacheKey{requestHash: "request", authHash: "auth", backoffHash: "provider"}
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int64
	fn := func(context.Context) quotaCallOutcome {
		calls.Add(1)
		close(started)
		<-release
		return quotaCallOutcome{hasResponse: true, response: apiCallResponse{StatusCode: http.StatusOK}}
	}
	ctx, cancel := context.WithCancel(context.Background())
	leaderDone := make(chan quotaCallOutcome, 1)
	go func() { leaderDone <- cache.do(ctx, key, fn) }()
	<-started
	cancel()
	waiterDone := make(chan quotaCallOutcome, 1)
	go func() { waiterDone <- cache.do(context.Background(), key, fn) }()
	close(release)
	select {
	case <-leaderDone:
	case <-time.After(time.Second):
		t.Fatal("canceled leader did not finish")
	}
	select {
	case outcome := <-waiterDone:
		if !outcome.successfulResponse() {
			t.Fatalf("waiter outcome = %+v, want successful shared result", outcome)
		}
	case <-time.After(time.Second):
		t.Fatal("waiter remained stranded after canceled leader")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("provider function calls = %d, want one shared flight", got)
	}
}

func TestAPICallQuotaRefreshUnknownEndpointRemainsGeneric(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	target := "https://example.invalid/v1/models"
	quotaCall(t, h, proxy, "credential-a", http.MethodGet, target, "same", "")
	quotaCall(t, h, proxy, "credential-a", http.MethodGet, target, "same", "")
	if got := proxy.count.Load(); got != 2 {
		t.Fatalf("provider call count = %d, want generic endpoint calls uncached", got)
	}
}

func TestAPICallQuotaRefreshTruncated429PreservesBackoff(t *testing.T) {
	for _, tokenRefresh := range []bool{false, true} {
		t.Run(strconv.FormatBool(tokenRefresh), func(t *testing.T) {
			proxy := newQuotaProxy(t)
			h := quotaHandler(proxy)
			now := time.Unix(1000, 0)
			h.quotaCache = newAPICallQuotaCache(func() time.Time { return now })
			proxy.setResponse(http.StatusTooManyRequests, http.Header{"Retry-After": {"120"}, "Content-Length": {"100"}}, "short")
			payload := `{"auth_index":"credential-a-claude","method":"GET","url":"https://api.anthropic.com/api/oauth/usage"}`
			wantStatus := http.StatusBadGateway
			if tokenRefresh {
				previousURL := antigravityOAuthTokenURL
				antigravityOAuthTokenURL = proxy.server.URL
				t.Cleanup(func() { antigravityOAuthTokenURL = previousURL })
				auth := h.authByIndex("credential-a-antigravity")
				auth.Metadata = map[string]any{"refresh_token": "test-refresh"}
				if _, errUpdate := h.authManager.Update(context.Background(), auth); errUpdate != nil {
					t.Fatal(errUpdate)
				}
				payload = `{"auth_index":"credential-a-antigravity","method":"POST","url":"https://daily-cloudcode-pa.googleapis.com/v1internal:retrieveUserQuotaSummary","header":{"Authorization":"Bearer $TOKEN$"},"data":"{}"}`
				wantStatus = http.StatusBadRequest
			}
			call := func() {
				recorder := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(recorder)
				c.Request = httptest.NewRequest(http.MethodPost, "/v0/management/api-call", strings.NewReader(payload))
				c.Request.Header.Set("Content-Type", "application/json")
				h.APICall(c)
				if recorder.Code != wantStatus {
					t.Fatalf("HTTP status = %d, want %d: %s", recorder.Code, wantStatus, recorder.Body.String())
				}
			}
			call()
			now = now.Add(61 * time.Second)
			call()
			if got := proxy.count.Load(); got != 1 {
				t.Fatalf("provider calls during Retry-After = %d, want 1", got)
			}
			now = now.Add(59 * time.Second)
			call()
			if got := proxy.count.Load(); got != 2 {
				t.Fatalf("provider calls at Retry-After expiry = %d, want 2", got)
			}
		})
	}
}

func TestAPICallQuotaRefreshCachedDatePreservesServerClockOffset(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	now := time.Unix(1000, 0).UTC()
	h.quotaCache = newAPICallQuotaCache(func() time.Time { return now })
	providerTime := now.Add(5 * time.Second)
	proxy.setResponse(http.StatusOK, http.Header{"Date": {providerTime.Format(http.TimeFormat)}}, `{"ok":true}`)
	url := "https://daily-cloudcode-pa.googleapis.com/v1internal:retrieveUserQuotaSummary"
	quotaCall(t, h, proxy, "credential-a-antigravity", http.MethodPost, url, "same", `{}`)
	for _, elapsed := range []time.Duration{30 * time.Second, 29 * time.Second} {
		now = now.Add(elapsed)
		response := quotaCall(t, h, proxy, "credential-a-antigravity", http.MethodPost, url, "same", `{}`)
		date, errParse := http.ParseTime(http.Header(response.Header).Get("Date"))
		if errParse != nil || date.Sub(now) != 5*time.Second {
			t.Fatalf("cached Date = %v, error = %v; want server offset +5s at %v", date, errParse, now)
		}
	}
	if got := proxy.count.Load(); got != 1 {
		t.Fatalf("provider calls = %d, want 1", got)
	}
}

func TestManualResetRejectsEarlierInFlightQuotaRead(t *testing.T) {
	for _, tc := range []struct{ provider, model, usage, reset, data, bar, body string }{
		{"claude", "claude-sonnet-4-5", claudeUsageQuotaURL, "https://api.anthropic.com/api/organizations/test/reset_rate_limits", `{"program":"cedar_ember","grant_id":"selected","request_id":"in-flight-reset"}`, "seven-day", `{"seven_day":{"utilization":100,"resets_at":"2099-01-01T00:00:00Z"}}`},
		{"codex", "gpt-5.5", codexUsageQuotaURL, codexConsumeURL, `{}`, "weekly", `{"rate_limit":{"allowed":false,"secondary_window":{"used_percent":100,"reset_at":4070908800,"limit_window_seconds":604800}}}`},
	} {
		t.Run(tc.provider, func(t *testing.T) {
			proxy := newQuotaProxy(t)
			h := quotaHandler(proxy)
			authID := "credential-a-" + tc.provider
			auth, _ := h.authManager.GetByID(authID)
			auth.Attributes = map[string]string{coreauth.AttributeQuotaReserve: fmt.Sprintf(`{%q:30}`, tc.bar)}
			auth, _ = h.authManager.Update(context.Background(), auth)
			if tc.provider == "claude" {
				proxy.setResponse(http.StatusOK, nil, `{"cedar_ember":{"grants":[{"id":"selected","clears":["five_hour","seven_day"]}]}}`)
				quotaCall(t, h, proxy, authID, http.MethodGet, claudeResetGrantsQuotaURL, "", "", true)
			}
			registry.GetGlobalRegistry().RegisterClient(authID, tc.provider, []*registry.ModelInfo{{ID: tc.model}})
			t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(authID) })
			h.authManager.ApplyQuotaReserveBars(auth, []coreauth.QuotaReserveBar{{ID: tc.bar, RemainingPercent: 0, ResetAt: time.Now().Add(time.Hour)}})
			if _, err := h.authManager.ApplyProviderQuotaReport(context.Background(), authID, true, time.Now().Add(time.Hour)); err != nil {
				t.Fatal(err)
			}
			started, release, done := make(chan struct{}, 1), make(chan struct{}), make(chan quotaCallOutcome, 1)
			var releaseOnce sync.Once
			releaseRead := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(releaseRead)
			proxy.setResponse(http.StatusOK, nil, tc.body)
			proxy.mu.Lock()
			proxy.gate, proxy.started = release, started
			proxy.mu.Unlock()
			go func() {
				done <- h.executeAPICall(context.Background(), http.MethodGet, tc.usage, "", auth, "", nil, "")
			}()
			<-started
			proxy.mu.Lock()
			proxy.gate, proxy.started = nil, nil
			proxy.mu.Unlock()
			proxy.setResponse(http.StatusOK, nil, `{"result":"reset"}`)
			reset := h.executeAPICall(context.Background(), http.MethodPost, tc.reset, "", auth, "", nil, tc.data)
			if !reset.successfulResponse() {
				t.Fatalf("reset failed: %+v", reset)
			}
			check := func() {
				current, _ := h.authManager.GetByID(authID)
				if current.Quota.Exceeded || current.Unavailable {
					t.Fatalf("credential remains blocked: %+v", current)
				}
				if _, held := h.authManager.QuotaReserveState(authID); held {
					t.Fatal("reserve remains held")
				}
			}
			check()
			releaseRead()
			if outcome := <-done; !outcome.successfulResponse() {
				t.Fatalf("usage failed: %+v", outcome)
			}
			check()
		})
	}
}

func TestDirectResetInvalidatesCachedReserveRead(t *testing.T) {
	for _, tc := range []struct {
		provider, usage, reset, data string
		headers                      map[string]string
	}{
		{"claude", claudeUsageQuotaURL, "https://api.anthropic.com/api/organizations/test/reset_rate_limits", `{}`, quotaReserveClaudeHeaders},
		{"codex", codexUsageQuotaURL, codexConsumeURL, `{}`, quotaReserveCodexHeaders},
	} {
		t.Run(tc.provider, func(t *testing.T) {
			proxy := newQuotaProxy(t)
			h := quotaHandler(proxy)
			auth, _ := h.authManager.GetByID("credential-a-" + tc.provider)
			proxy.setResponse(http.StatusOK, nil, `{"before":true}`)
			if _, err := h.quotaReserveFetch(context.Background(), auth, tc.usage, tc.headers); err != nil {
				t.Fatal(err)
			}
			proxy.setResponse(http.StatusOK, nil, `{"result":"reset"}`)
			outcome := h.executeAPICall(context.Background(), http.MethodPost, tc.reset, "", auth, "", nil, tc.data)
			if !outcome.successfulResponse() {
				t.Fatalf("reset failed: %+v", outcome)
			}
			proxy.setResponse(http.StatusOK, nil, `{"after":true}`)
			got, err := h.quotaReserveFetch(context.Background(), auth, tc.usage, tc.headers)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != `{"after":true}` {
				t.Fatalf("reserve probe used stale cached response: %s", got)
			}
		})
	}
}

func TestCoreResetChangesCachedReserveReadGeneration(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	auth, _ := h.authManager.GetByID("credential-a-claude")
	proxy.setResponse(http.StatusOK, nil, `{"before":true}`)
	if _, err := h.quotaReserveFetch(context.Background(), auth, claudeUsageQuotaURL, quotaReserveClaudeHeaders); err != nil {
		t.Fatal(err)
	}
	if _, err := h.authManager.ApplyProviderQuotaReset(context.Background(), auth.ID, nil, nil); err != nil {
		t.Fatal(err)
	}
	proxy.setResponse(http.StatusOK, nil, `{"after":true}`)
	got, err := h.quotaReserveFetch(context.Background(), auth, claudeUsageQuotaURL, quotaReserveClaudeHeaders)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != `{"after":true}` {
		t.Fatalf("reserve probe used pre-reset cache: %s", got)
	}
}

func TestCoreResetPreservesQuotaReadBackoff(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	auth, _ := h.authManager.GetByID("credential-a-claude")
	proxy.setResponse(http.StatusTooManyRequests, http.Header{"Retry-After": []string{"180"}}, `{"error":"limited"}`)
	if _, err := h.quotaReserveFetch(context.Background(), auth, claudeUsageQuotaURL, quotaReserveClaudeHeaders); err == nil {
		t.Fatal("expected rate limit")
	}
	if _, err := h.authManager.ApplyProviderQuotaReset(context.Background(), auth.ID, nil, nil); err != nil {
		t.Fatal(err)
	}
	proxy.setResponse(http.StatusOK, nil, `{"after":true}`)
	if _, err := h.quotaReserveFetch(context.Background(), auth, claudeUsageQuotaURL, quotaReserveClaudeHeaders); err == nil {
		t.Fatal("reset cleared rate-limit backoff")
	}
	if got := proxy.count.Load(); got != 1 {
		t.Fatalf("provider calls = %d, want 1", got)
	}
}

// Claude quota reads (usage, profile, reset grants) are cached for ten minutes,
// longer than other providers, to keep the panel from tripping Anthropic's
// rate limit on its OAuth endpoints.
func TestAPICallClaudeQuotaCacheLastsTenMinutes(t *testing.T) {
	proxy := newQuotaProxy(t)
	manager := coreauth.NewManager(nil, nil, nil)
	auth := &coreauth.Auth{ID: "claude-cache-ttl", Index: "claude-cache-ttl", Provider: "claude", Status: coreauth.StatusActive}
	if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}
	now := time.Now()
	h := &Handler{
		cfg:         &config.Config{SDKConfig: sdkconfig.SDKConfig{ProxyURL: ""}},
		authManager: manager,
		quotaCache:  newAPICallQuotaCache(func() time.Time { return now }),
	}
	proxy.setResponse(http.StatusOK, nil, `{"five_hour":{"utilization":10}}`)
	quotaCall(t, h, proxy, auth.Index, http.MethodGet, claudeUsageQuotaURL, "same", "")
	now = now.Add(10*time.Minute - time.Second)
	quotaCall(t, h, proxy, auth.Index, http.MethodGet, claudeUsageQuotaURL, "same", "")
	if got := proxy.count.Load(); got != 1 {
		t.Fatalf("provider calls within ten minutes = %d, want 1", got)
	}
	now = now.Add(2 * time.Second)
	quotaCall(t, h, proxy, auth.Index, http.MethodGet, claudeUsageQuotaURL, "same", "")
	if got := proxy.count.Load(); got != 2 {
		t.Fatalf("provider calls after ten minutes = %d, want 2", got)
	}
}

func TestAPICallV8SharesClaudeUsageCache(t *testing.T) {
	proxy := newQuotaProxy(t)
	h := quotaHandler(proxy)
	now := time.Unix(1000, 0)
	h.quotaCache = newAPICallQuotaCache(func() time.Time { return now })
	proxy.setResponse(http.StatusOK, http.Header{"Set-Cookie": {"session=secret"}}, `{"five_hour":{"utilization":10},"nested":{"token":"test-token"}}`)
	call := func(authID, agent string, readOnly, force bool, extra map[string]string) *httptest.ResponseRecorder {
		t.Helper()
		headers := map[string]string{
			"Authorization": "Bearer $TOKEN$", "User-Agent": agent,
			"anthropic-beta": "oauth-2025-04-20", "Accept": "application/json",
		}
		for name, value := range extra {
			headers[name] = value
		}
		payload, err := json.Marshal(map[string]any{
			"auth_index": authID, "method": http.MethodGet, "url": claudeUsageQuotaURL, "header": headers, "force_refresh": force,
		})
		if err != nil {
			t.Fatal(err)
		}
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest(http.MethodPost, "/v8/management/requests/api-call", bytes.NewReader(payload))
		c.Request.Header.Set("Content-Type", "application/json")
		c.Set(ConfigV8ContextKey, true)
		if readOnly {
			c.Set(managementScopeContextKey, config.ManagementScopeReadOnly)
		}
		h.APICall(c)
		return recorder
	}
	const authID = "credential-a-claude"
	requireCalls := func(want int64) {
		t.Helper()
		if got := proxy.count.Load(); got != want {
			t.Fatalf("upstream calls = %d, want %d", got, want)
		}
	}
	admin := call(authID, "claude-cli/2.1.280 (external, cli)", false, false, map[string]string{"Content-Type": "application/json"})
	readOnly := call(authID, "claude-code/2.1.273", true, false, nil)
	for _, response := range []*httptest.ResponseRecorder{admin, readOnly} {
		if response.Code != http.StatusOK || strings.Contains(response.Body.String(), "test-token") || strings.Contains(response.Body.String(), "Set-Cookie") {
			t.Fatalf("shared response = %d %s", response.Code, response.Body.String())
		}
	}
	auth := h.authByIndex(authID)
	if _, err := runUsageProbeResponse(t.Context(), h, auth, "Claude", claudeUsageQuotaURL, true); err != nil {
		t.Fatal(err)
	}
	requireCalls(1)
	// Use a fresh cache so the foreground read is the only possible cache leader.
	h.quotaCache = newAPICallQuotaCache(func() time.Time { return now })
	call(authID, "cpamc", false, false, nil)
	bars, err := h.QuotaReserveBars(t.Context(), auth)
	if err != nil || len(bars) != 1 || bars[0].RemainingPercent != 90 {
		t.Fatalf("reserve bars = %v, %v", bars, err)
	}
	requireCalls(2)

	if denied := call(authID, "readonly", true, false, map[string]string{"Host": "different.example"}); denied.Code != http.StatusForbidden {
		t.Fatalf("unauthorized override returned %d", denied.Code)
	}
	call(authID, "custom", false, false, map[string]string{"Authorization": "Bearer different"})
	requireCalls(3)
	call("credential-b-claude", "t3-code", false, false, nil)
	requireCalls(4)
	call(authID, "t3-code", true, true, nil)
	requireCalls(5)
	now = now.Add(9 * time.Minute)
	call(authID, "cpamc", false, false, nil)
	requireCalls(5)
	now = now.Add(time.Minute)
	if _, err := runUsageProbeResponse(t.Context(), h, auth, "Claude", claudeUsageQuotaURL, true); err != nil {
		t.Fatal(err)
	}
	call(authID, "t3-code", false, false, nil)
	requireCalls(6)
}

func TestBackgroundClaudeQuotaStopsOnOrganizationHold(t *testing.T) {
	for _, fixture := range []struct {
		status int
		body   string
	}{
		{http.StatusBadRequest, `{"error":"invalid_grant","error_description":"organization_on_hold"}`},
		{http.StatusForbidden, `{"error":{"message":"This organization has been disabled."}}`},
	} {
		t.Run(strconv.Itoa(fixture.status), func(t *testing.T) {
			proxy := newQuotaProxy(t)
			h := quotaHandler(proxy)
			proxy.setResponse(fixture.status, nil, fixture.body)
			auth := h.authByIndex("credential-a-claude")
			for range 2 {
				if _, err := runUsageProbeResponse(t.Context(), h, auth, "Claude", claudeUsageQuotaURL, true); err == nil {
					t.Fatal("held quota request succeeded")
				}
			}
			current, _ := h.authManager.GetByID(auth.ID)
			if !current.Disabled || current.Status != coreauth.StatusDisabled || proxy.count.Load() != 1 {
				t.Fatalf("credential disabled=%v status=%s after %d calls", current.Disabled, current.Status, proxy.count.Load())
			}
		})
	}
}

func TestClaudeUsageBackgroundIsolatesAlternateBearer(t *testing.T) {
	for _, inFlight := range []bool{false, true} {
		t.Run(fmt.Sprintf("in-flight=%t", inFlight), func(t *testing.T) {
			proxy := newQuotaProxy(t)
			h := quotaHandler(proxy)
			const authID = "credential-a-claude"
			call := func(bearer string) *httptest.ResponseRecorder {
				payload := []byte(fmt.Sprintf(`{"auth_index":%q,"method":"GET","url":%q,"header":{"Authorization":%q}}`, authID, claudeUsageQuotaURL, bearer))
				recorder := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(recorder)
				c.Request = httptest.NewRequest(http.MethodPost, "/v8/management/requests/api-call", bytes.NewReader(payload))
				c.Request.Header.Set("Content-Type", "application/json")
				c.Set(ConfigV8ContextKey, true)
				h.APICall(c)
				return recorder
			}
			const alternateBody = `{"five_hour":{"utilization":99}}`
			proxy.setResponse(http.StatusOK, nil, alternateBody)
			var alternate *httptest.ResponseRecorder
			if inFlight {
				started, release := make(chan struct{}, 1), make(chan struct{})
				proxy.mu.Lock()
				proxy.started, proxy.gate = started, release
				proxy.mu.Unlock()
				completed := make(chan *httptest.ResponseRecorder, 1)
				go func() { completed <- call("Bearer alternate") }()
				t.Cleanup(func() {
					close(release)
					<-completed
				})
				select {
				case <-started:
				case result := <-completed:
					// Leave the response available for cleanup.
					completed <- result
					t.Fatalf("alternate request did not reach upstream: %d %s", result.Code, result.Body)
				}
				proxy.setGate(nil)
			} else {
				alternate = call("Bearer alternate")
				if alternate.Code != http.StatusOK || !strings.Contains(alternate.Body.String(), "99") {
					t.Fatalf("alternate usage = %d %s", alternate.Code, alternate.Body)
				}
			}
			const configuredBody = `{"five_hour":{"utilization":10}}`
			proxy.setResponse(http.StatusOK, nil, configuredBody)
			auth := h.authByIndex(authID)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			got, err := runUsageProbeResponse(ctx, h, auth, "Claude", claudeUsageQuotaURL, true)
			if err != nil || got.response.Body != configuredBody || proxy.count.Load() != 2 {
				t.Fatalf("configured probe = %s, %v, upstream calls = %d", got.response.Body, err, proxy.count.Load())
			}
			for _, bearer := range []string{"Bearer $TOKEN$", "Bearer test-token"} {
				response := call(bearer)
				if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "10") || proxy.count.Load() != 2 {
					t.Fatalf("configured foreground read = %d %s, upstream calls = %d", response.Code, response.Body, proxy.count.Load())
				}
			}
			if !inFlight {
				alternate = call("Bearer alternate")
				if alternate.Code != http.StatusOK || !strings.Contains(alternate.Body.String(), "99") || proxy.count.Load() != 2 {
					t.Fatalf("alternate usage = %d %s, upstream calls = %d", alternate.Code, alternate.Body, proxy.count.Load())
				}
			}
		})
	}
}

func TestClaudeReserveStopsOnOrganizationHold(t *testing.T) {
	for _, collectorFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("collector-first=%t", collectorFirst), func(t *testing.T) {
			proxy := newQuotaProxy(t)
			h := quotaHandler(proxy)
			queued := h.authByIndex("credential-a-claude")
			proxy.setResponse(http.StatusForbidden, nil, `{"error":{"message":"This organization has been disabled."}}`)
			if collectorFirst {
				if _, err := runUsageProbeResponse(t.Context(), h, queued, "Claude", claudeUsageQuotaURL, true); err == nil {
					t.Fatal("held collector probe succeeded")
				}
			}
			if _, err := h.QuotaReserveBars(t.Context(), queued); err == nil {
				t.Fatal("held reserve probe succeeded")
			}
			current, _ := h.authManager.GetByID(queued.ID)
			if !current.Disabled || current.Status != coreauth.StatusDisabled || proxy.count.Load() != 1 {
				t.Fatalf("credential disabled=%v status=%s after %d calls", current.Disabled, current.Status, proxy.count.Load())
			}
		})
	}
}
