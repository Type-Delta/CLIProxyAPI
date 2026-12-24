package usage

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/routing"
)

// DefaultServiceTier is retained for direct SDK and non-OpenAI usage callers.
const DefaultServiceTier = "default"

// AutoServiceTier is the OpenAI request semantics when service_tier is omitted.
// OpenAI HTTP handlers set it explicitly, without changing other providers'
// historical direct-SDK default.
const AutoServiceTier = "auto"

// Record contains the usage statistics captured for a single provider request.
type Record struct {
	// RoutingTrace is the immutable credential-selection snapshot for this attempt.
	RoutingTrace *routing.Trace
	// ProxyRequestID correlates all upstream attempts made for one proxy request.
	ProxyRequestID string
	// RequestIDQuality reports whether ProxyRequestID came from proxy middleware
	// or was generated for a direct SDK record.
	RequestIDQuality RequestIDQuality
	// RequestID uniquely identifies this specific model execution instance (UUID v4).
	RequestID string
	// TraceID identifies the parent inbound HTTP request when available.
	TraceID string
	// SelectionID identifies the scheduler selection decision that produced this usage record when available.
	SelectionID string
	// HomeSelection carries deferred accounting for reused Home dispatches.
	HomeSelection *HomeSelection
	Provider      string
	// BaseURL stores the configured upstream base URL when available.
	BaseURL string
	// ExecutorType stores the concrete executor type that handled the request.
	ExecutorType string
	Model        string
	Alias        string
	APIKey       string
	// IsNativeKey reports whether the client API key was authenticated by CPA's native config provider.
	IsNativeKey bool
	// AccessProvider identifies the client request authentication provider.
	AccessProvider  string
	SessionID       string
	ParentSessionID string
	AuthID          string
	AuthIndex       string
	// AccountID stores the optional operator-configured logical account identifier for configured API keys.
	AccountID string
	// AccessTokenSHA256 identifies the OAuth token version without exposing the token.
	AccessTokenSHA256 string
	AuthType          string
	Source            string
	// EndpointClass is a bounded semantic route class, never a raw URL.
	EndpointClass string
	// ClientMethod and ClientPath describe the downstream request line (route path, never a query string).
	ClientMethod string
	ClientPath   string
	// ReceivedAt is when the proxy accepted the downstream request.
	ReceivedAt time.Time
	// UpstreamMethod and UpstreamURL describe the provider request; the URL never carries a query string.
	UpstreamMethod string
	UpstreamURL    string
	// UpstreamSentAt is the current provider dispatch, matching the local latency origin.
	UpstreamSentAt time.Time
	// UpstreamStatusCode is the provider HTTP status for both successful and failed attempts.
	UpstreamStatusCode int
	// ReasoningEffort stores the translated upstream thinking level for request event logs.
	ReasoningEffort string
	// RequestedReasoningEffort overrides the client context for provider-specific model aliases.
	RequestedReasoningEffort string
	// ServiceTier stores the client-requested service tier.
	ServiceTier string
	// EffectiveServiceTier stores the tier in the final outbound request after
	// protocol translation and payload defaults or overrides.
	EffectiveServiceTier string
	// RequestServiceTier is a deprecated input-only alias retained for existing
	// plugin callers. It is normalized into ServiceTier and never emitted.
	RequestServiceTier string
	// ResponseServiceTier stores the final tier reported by the upstream response.
	ResponseServiceTier string
	// ResponseModel stores the model name reported by the upstream response, empty when unknown.
	ResponseModel string
	// Generate reports whether the client requested actual generation.
	// nil or true means generation is enabled; only an explicit false disables generation.
	// Use GenerateFlag to set the value and GenerateEnabled to read it with the default.
	Generate *bool
	// Stream reports whether the request was executed in streaming mode.
	Stream bool
	// StreamKnown distinguishes an explicit nonstream request from unknown mode.
	StreamKnown bool
	RequestedAt time.Time
	Latency     time.Duration
	TTFT        time.Duration
	// GenerationTime measures first-to-last substantive token arrivals on the local monotonic clock.
	// nil means the request did not expose observable streaming token boundaries.
	GenerationTime *time.Duration
	// OutputTiming retains source-reader evidence for a matching arrival rate.
	OutputTiming *OutputTiming
	// FirstTokenLatency measures dispatch to the first substantive streaming token, without TTFT fallback.
	// nil means no substantive token was observed on a measured transport.
	FirstTokenLatency *time.Duration
	// RoutingTime measures request receipt to the first provider dispatch, shared across retries.
	RoutingTime *time.Duration
	// ProviderLatency measures dispatch to response headers or a WebSocket application frame, including network time.
	// nil means no response was observed on a measured transport.
	ProviderLatency    *time.Duration
	Outcome            string
	FailureHop         string
	CancellationSource string
	Failed             bool
	Fail               Failure
	Detail             Detail
	// ResponseHeaders stores a snapshot of upstream response headers for usage sinks.
	ResponseHeaders http.Header
}

// FailureStreamTruncatedCode marks a locally synthesized failure for an
// accepted upstream stream that ended without its terminal frame.
const FailureStreamTruncatedCode = "stream_truncated"

// FailureRequestScopedCode marks failures belonging to the request rather than
// the selected credential, including local capability validation failures.
const FailureRequestScopedCode = "request_scoped"

// FailureForceCooldownCode marks failures matched by a request-scoped error rule
// configured with a cooldown action (stop-and-cooldown or continue-and-cooldown).
const FailureForceCooldownCode = "force_cooldown"

// Failure carries one execution outcome from the provider to usage sinks and Home.
type Failure struct {
	// Canceled preserves typed error identity before diagnostic serialization.
	Canceled   bool   `json:"canceled,omitempty"`
	StatusCode int    `json:"status_code"`
	Body       string `json:"body"`
	// Code carries structured failure classification across usage sinks.
	Code            string `json:"code,omitempty"`
	CredentialScope bool   `json:"credential_scope,omitempty"`
	// StateOnly updates credential health after the execution was already counted.
	StateOnly  bool           `json:"state_only,omitempty"`
	RetryAfter *time.Duration `json:"retry_after_ns,omitempty"`
}

// Detail holds the token and structured usage breakdown captured from an upstream response.
type Detail struct {
	// ProviderCredits is the canonical reported credit quantity; empty means absent.
	ProviderCredits     string
	InputTokens         int64
	OutputTokens        int64
	ReasoningTokens     int64
	CachedTokens        int64
	CacheReadTokens     int64
	CacheCreationTokens int64
	TotalTokens         int64
	TokenBreakdown      TokenBreakdown
	ResponseServiceTier string
	// TokenQuality distinguishes exact upstream usage from estimates and
	// responses where token data was unavailable. An empty value is inferred.
	TokenQuality TokenQuality
	// RawUsage holds the provider usage node the detail was parsed from, bounded to MaxRawUsageBytes.
	// Raw diagnostics remain bounded independently of structured fields.
	RawUsage string

	CacheCreation5mTokens    *int64
	CacheCreation30mTokens   *int64
	CacheCreation1hTokens    *int64
	CacheCreation12hTokens   *int64
	TextInputTokens          *int64
	ImageInputTokens         *int64
	AudioInputTokens         *int64
	VideoInputTokens         *int64
	FileInputTokens          *int64
	CachedTextTokens         *int64
	CachedImageTokens        *int64
	CachedAudioTokens        *int64
	TextOutputTokens         *int64
	ImageOutputTokens        *int64
	AudioOutputTokens        *int64
	AcceptedPredictionTokens *int64
	RejectedPredictionTokens *int64
	CacheDetails             *CacheDetails
	WebSearchRequests        *int64
	ImageCount               *int64
	RequestedImageDetails    *ImageDetails
	ImageDetails             *ImageDetails
	MediaCounts              *MediaCounts
	ToolUsageDetails         *ToolUsageDetails
	Iterations               *[]IterationUsage
	CostDetails              *CostDetails
	Measurements             *[]Measurement
	Speed                    string
	InferenceGeo             string
	UpstreamServiceTier      string
}

// MaxRawUsageBytes bounds Detail.RawUsage.
const MaxRawUsageBytes = 40 * 1024

// MaxUpstreamURLBytes bounds Record.UpstreamURL.
const MaxUpstreamURLBytes = 512

// TokenQuality describes the reliability of normalized token accounting.
type TokenQuality string

const (
	TokenQualityExact     TokenQuality = "exact"
	TokenQualityEstimated TokenQuality = "estimated"
	TokenQualityMissing   TokenQuality = "missing"
)

type requestedModelAliasContextKey struct{}
type reasoningEffortContextKey struct{}
type serviceTierContextKey struct{}
type generateContextKey struct{}
type streamContextKey struct{}
type endpointClassContextKey struct{}
type requestReceivedAtContextKey struct{}
type clientRequestLineContextKey struct{}

type requestRoutingTiming struct {
	receivedAt time.Time
	once       sync.Once
	duration   time.Duration
}

type clientRequestLine struct {
	method string
	path   string
}

// WithRequestReceivedAt stores when the proxy accepted the downstream request.
func WithRequestReceivedAt(ctx context.Context, receivedAt time.Time) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if receivedAt.IsZero() {
		return ctx
	}
	return context.WithValue(ctx, requestReceivedAtContextKey{}, &requestRoutingTiming{receivedAt: receivedAt})
}

// RequestReceivedAtFromContext returns the downstream request arrival time, or zero.
func RequestReceivedAtFromContext(ctx context.Context) time.Time {
	if ctx == nil {
		return time.Time{}
	}
	timing, _ := ctx.Value(requestReceivedAtContextKey{}).(*requestRoutingTiming)
	if timing == nil {
		return time.Time{}
	}
	return timing.receivedAt
}

// InheritRequestTiming preserves the shared first-dispatch observation across execution contexts.
func InheritRequestTiming(ctx, source context.Context) context.Context {
	if source == nil {
		return ctx
	}
	if timing, ok := source.Value(requestReceivedAtContextKey{}).(*requestRoutingTiming); ok {
		return context.WithValue(ctx, requestReceivedAtContextKey{}, timing)
	}
	return ctx
}

// ObserveRequestRouting records receipt to the first dispatch once for all request attempts.
func ObserveRequestRouting(ctx context.Context, dispatchAt time.Time) *time.Duration {
	if ctx == nil {
		return nil
	}
	timing, _ := ctx.Value(requestReceivedAtContextKey{}).(*requestRoutingTiming)
	if timing == nil || dispatchAt.Before(timing.receivedAt) {
		return nil
	}
	timing.once.Do(func() { timing.duration = dispatchAt.Sub(timing.receivedAt) })
	duration := timing.duration
	return &duration
}

// WithClientRequestLine stores the downstream HTTP method and route path (never a query string).
func WithClientRequestLine(ctx context.Context, method, path string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	method = truncateUTF8(strings.TrimSpace(method), 16)
	path = truncateUTF8(strings.TrimSpace(path), 256)
	if method == "" && path == "" {
		return ctx
	}
	return context.WithValue(ctx, clientRequestLineContextKey{}, clientRequestLine{method: method, path: path})
}

// ClientRequestLineFromContext returns the downstream method and path stored in ctx.
func ClientRequestLineFromContext(ctx context.Context) (method, path string) {
	if ctx == nil {
		return "", ""
	}
	line, _ := ctx.Value(clientRequestLineContextKey{}).(clientRequestLine)
	return line.method, line.path
}

type executionRequestIDContextKey struct{}
type executionTraceIDContextKey struct{}
type selectionIDContextKey struct{}
type apiKeyContextKey struct{}
type accessProviderContextKey struct{}
type isNativeKeyContextKey struct{}
type capturedIdentityContextKey struct{}

type capturedIdentityHolder struct {
	mu             sync.RWMutex
	apiKey         string
	accessProvider string
	isNativeKey    bool
	hasNativeKey   bool
}

// WithExecutionRequestID attaches a specific execution instance request ID to the context.
func WithExecutionRequestID(ctx context.Context, requestID string) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return context.WithValue(ctx, executionRequestIDContextKey{}, strings.TrimSpace(requestID))
}

// ExecutionRequestIDFromContext retrieves the execution instance request ID from the context.
func ExecutionRequestIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v, ok := ctx.Value(executionRequestIDContextKey{}).(string); ok {
		return v
	}
	return ""
}

// WithTraceID attaches the parent inbound HTTP request ID to the context.
func WithTraceID(ctx context.Context, traceID string) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return context.WithValue(ctx, executionTraceIDContextKey{}, strings.TrimSpace(traceID))
}

// TraceIDFromContext retrieves the parent inbound HTTP request ID from the context.
func TraceIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v, ok := ctx.Value(executionTraceIDContextKey{}).(string); ok {
		return v
	}
	return ""
}

// WithSelectionID attaches the scheduler selection ID for the selected credential to the context.
func WithSelectionID(ctx context.Context, selectionID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, selectionIDContextKey{}, strings.TrimSpace(selectionID))
}

// SelectionIDFromContext retrieves the scheduler selection ID from the context.
func SelectionIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	raw := ctx.Value(selectionIDContextKey{})
	switch value := raw.(type) {
	case string:
		return strings.TrimSpace(value)
	case []byte:
		return strings.TrimSpace(string(value))
	default:
		return ""
	}
}

// WithRequestedModelAlias stores the client-requested model name for usage sinks.
func WithRequestedModelAlias(ctx context.Context, alias string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	alias = strings.TrimSpace(alias)
	if alias == "" {
		return ctx
	}
	return context.WithValue(ctx, requestedModelAliasContextKey{}, alias)
}

// RequestedModelAliasFromContext returns the client-requested model name stored in ctx.
func RequestedModelAliasFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	raw := ctx.Value(requestedModelAliasContextKey{})
	switch value := raw.(type) {
	case string:
		return strings.TrimSpace(value)
	case []byte:
		return strings.TrimSpace(string(value))
	default:
		return ""
	}
}

// WithReasoningEffort stores the client-requested reasoning effort for usage sinks.
func WithReasoningEffort(ctx context.Context, effort string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	effort = strings.TrimSpace(effort)
	if effort == "" {
		return ctx
	}
	return context.WithValue(ctx, reasoningEffortContextKey{}, effort)
}

// ReasoningEffortFromContext returns the client-requested reasoning effort stored in ctx.
func ReasoningEffortFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	raw := ctx.Value(reasoningEffortContextKey{})
	switch value := raw.(type) {
	case string:
		return strings.TrimSpace(value)
	case []byte:
		return strings.TrimSpace(string(value))
	default:
		return ""
	}
}

// WithServiceTier stores the client-requested service tier for usage sinks.
func WithServiceTier(ctx context.Context, tier string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	tier = strings.TrimSpace(tier)
	if tier == "" {
		tier = DefaultServiceTier
	}
	return context.WithValue(ctx, serviceTierContextKey{}, tier)
}

// ServiceTierFromContext returns the client-requested service tier stored in ctx.
func ServiceTierFromContext(ctx context.Context) string {
	if ctx == nil {
		return DefaultServiceTier
	}
	raw := ctx.Value(serviceTierContextKey{})
	switch value := raw.(type) {
	case string:
		tier := strings.TrimSpace(value)
		if tier == "" {
			return DefaultServiceTier
		}
		return tier
	case []byte:
		tier := strings.TrimSpace(string(value))
		if tier == "" {
			return DefaultServiceTier
		}
		return tier
	default:
		return DefaultServiceTier
	}
}

// WithGenerate stores whether the client requested actual generation for usage sinks.
// Missing context values default to true; only an explicit false disables generation.
func WithGenerate(ctx context.Context, generate bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, generateContextKey{}, generate)
}

// GenerateFromContext returns whether the client requested actual generation.
// Missing values default to true.
func GenerateFromContext(ctx context.Context) bool {
	if ctx == nil {
		return true
	}
	raw := ctx.Value(generateContextKey{})
	switch value := raw.(type) {
	case bool:
		return value
	default:
		return true
	}
}

// WithStream stores whether the request was executed in streaming mode for usage sinks.
func WithStream(ctx context.Context, stream bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, streamContextKey{}, stream)
}

// StreamFromContext returns whether the request was executed in streaming mode.
// Missing values default to false.
func StreamFromContext(ctx context.Context) bool {
	stream, _ := LookupStreamFromContext(ctx)
	return stream
}

// LookupStreamFromContext returns the client request mode and whether it was supplied.
func LookupStreamFromContext(ctx context.Context) (bool, bool) {
	if ctx == nil {
		return false, false
	}
	raw := ctx.Value(streamContextKey{})
	switch value := raw.(type) {
	case bool:
		return value, true
	default:
		return false, false
	}
}

// WithAccessProvider stores the client authentication provider identifier for usage sinks.
func WithAccessProvider(ctx context.Context, provider string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	provider = strings.TrimSpace(provider)
	if provider == "" {
		return ctx
	}
	ctx = context.WithValue(ctx, accessProviderContextKey{}, provider)
	if holder, ok := ctx.Value(capturedIdentityContextKey{}).(*capturedIdentityHolder); ok && holder != nil {
		holder.mu.RLock()
		cloned := &capturedIdentityHolder{
			apiKey:         holder.apiKey,
			accessProvider: provider,
			isNativeKey:    holder.isNativeKey,
			hasNativeKey:   holder.hasNativeKey,
		}
		holder.mu.RUnlock()
		ctx = context.WithValue(ctx, capturedIdentityContextKey{}, cloned)
	}
	return ctx
}

// WithAPIKey stores the client API key for usage sinks.
func WithAPIKey(ctx context.Context, apiKey string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	apiKey = strings.TrimSpace(apiKey)
	if apiKey == "" {
		return ctx
	}
	ctx = context.WithValue(ctx, apiKeyContextKey{}, apiKey)
	if holder, ok := ctx.Value(capturedIdentityContextKey{}).(*capturedIdentityHolder); ok && holder != nil {
		holder.mu.RLock()
		cloned := &capturedIdentityHolder{
			apiKey:         apiKey,
			accessProvider: holder.accessProvider,
			isNativeKey:    holder.isNativeKey,
			hasNativeKey:   holder.hasNativeKey,
		}
		holder.mu.RUnlock()
		ctx = context.WithValue(ctx, capturedIdentityContextKey{}, cloned)
	}
	return ctx
}

// WithCapturedIdentity stores an authoritative snapshot of the request's usage identity
// (including empty values) so later asynchronous calls do not read a reused gin.Context.
func WithCapturedIdentity(ctx context.Context, apiKey, accessProvider string, isNativeKey ...bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	holder := &capturedIdentityHolder{
		apiKey:         strings.TrimSpace(apiKey),
		accessProvider: strings.TrimSpace(accessProvider),
	}
	if len(isNativeKey) > 0 {
		holder.isNativeKey = isNativeKey[0]
		holder.hasNativeKey = true
	}
	return context.WithValue(ctx, capturedIdentityContextKey{}, holder)
}

// CaptureIdentity snapshots the current request's usage identity into ctx while the
// HTTP handler is active so post-handler goroutines never read a reused gin.Context.
func CaptureIdentity(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	if HasCapturedIdentity(ctx) {
		return ctx
	}
	apiKey := apiKeyFromGinContext(ctx)
	if apiKey == "" {
		apiKey = APIKeyFromContext(ctx)
	}
	accessProvider := AccessProviderFromContext(ctx)
	if isNative, ok := IsNativeKeyFromContext(ctx); ok {
		return WithCapturedIdentity(ctx, apiKey, accessProvider, isNative)
	}
	if accessProvider != "" {
		return WithCapturedIdentity(ctx, apiKey, accessProvider, IsNativeAccessProvider(accessProvider))
	}
	return WithCapturedIdentity(ctx, apiKey, accessProvider)
}

// HasCapturedIdentity reports whether ctx holds a captured usage identity snapshot.
func HasCapturedIdentity(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	holder, ok := ctx.Value(capturedIdentityContextKey{}).(*capturedIdentityHolder)
	return ok && holder != nil
}

// SetCapturedAPIKey updates the captured API key in ctx when an identity snapshot holder exists.
func SetCapturedAPIKey(ctx context.Context, apiKey string) {
	if ctx == nil {
		return
	}
	if holder, ok := ctx.Value(capturedIdentityContextKey{}).(*capturedIdentityHolder); ok && holder != nil {
		holder.mu.Lock()
		holder.apiKey = strings.TrimSpace(apiKey)
		holder.mu.Unlock()
	}
}

func contextValueGetter(ctx context.Context) interface{ Get(string) (any, bool) } {
	if ctx == nil {
		return nil
	}
	raw := ctx.Value("gin")
	if raw == nil {
		return nil
	}
	rv := reflect.ValueOf(raw)
	if rv.Kind() == reflect.Ptr && rv.IsNil() {
		return nil
	}
	getter, ok := raw.(interface{ Get(string) (any, bool) })
	if !ok {
		return nil
	}
	return getter
}

func apiKeyFromGinContext(ctx context.Context) string {
	if ginCtx := contextValueGetter(ctx); ginCtx != nil {
		if v, exists := ginCtx.Get("userApiKey"); exists {
			switch value := v.(type) {
			case string:
				return strings.TrimSpace(value)
			case fmt.Stringer:
				return strings.TrimSpace(value.String())
			default:
				return strings.TrimSpace(fmt.Sprintf("%v", value))
			}
		}
	}
	return ""
}

// APIKeyFromContext returns the client API key stored in ctx or gin.Context.
func APIKeyFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if holder, ok := ctx.Value(capturedIdentityContextKey{}).(*capturedIdentityHolder); ok && holder != nil {
		holder.mu.RLock()
		key := holder.apiKey
		holder.mu.RUnlock()
		return key
	}
	raw := ctx.Value(apiKeyContextKey{})
	switch value := raw.(type) {
	case string:
		return strings.TrimSpace(value)
	case []byte:
		return strings.TrimSpace(string(value))
	}
	return apiKeyFromGinContext(ctx)
}

// AccessProviderFromContext returns the client authentication provider stored in ctx.
func AccessProviderFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if holder, ok := ctx.Value(capturedIdentityContextKey{}).(*capturedIdentityHolder); ok && holder != nil {
		holder.mu.RLock()
		provider := holder.accessProvider
		holder.mu.RUnlock()
		return provider
	}
	raw := ctx.Value(accessProviderContextKey{})
	switch value := raw.(type) {
	case string:
		return strings.TrimSpace(value)
	case []byte:
		return strings.TrimSpace(string(value))
	}
	if ginCtx := contextValueGetter(ctx); ginCtx != nil {
		if v, exists := ginCtx.Get("accessProvider"); exists {
			switch value := v.(type) {
			case string:
				return strings.TrimSpace(value)
			case []byte:
				return strings.TrimSpace(string(value))
			}
		}
	}
	return ""
}

// WithIsNativeKey stores whether the client API key is native to CPA for usage sinks.
func WithIsNativeKey(ctx context.Context, isNative bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = context.WithValue(ctx, isNativeKeyContextKey{}, isNative)
	if holder, ok := ctx.Value(capturedIdentityContextKey{}).(*capturedIdentityHolder); ok && holder != nil {
		holder.mu.RLock()
		cloned := &capturedIdentityHolder{
			apiKey:         holder.apiKey,
			accessProvider: holder.accessProvider,
			isNativeKey:    isNative,
			hasNativeKey:   true,
		}
		holder.mu.RUnlock()
		ctx = context.WithValue(ctx, capturedIdentityContextKey{}, cloned)
	}
	return ctx
}

// IsNativeKeyFromContext returns whether the client API key is native to CPA if explicitly set in ctx.
func IsNativeKeyFromContext(ctx context.Context) (bool, bool) {
	if ctx == nil {
		return false, false
	}
	if holder, ok := ctx.Value(capturedIdentityContextKey{}).(*capturedIdentityHolder); ok && holder != nil {
		holder.mu.RLock()
		isNative, hasNative := holder.isNativeKey, holder.hasNativeKey
		holder.mu.RUnlock()
		if hasNative {
			return isNative, true
		}
	}
	raw := ctx.Value(isNativeKeyContextKey{})
	if value, ok := raw.(bool); ok {
		return value, true
	}
	return false, false
}

// IsNativeAccessProvider reports whether provider represents CPA's built-in inline key provider.
func IsNativeAccessProvider(provider string) bool {
	p := strings.TrimSpace(provider)
	return strings.EqualFold(p, "config-inline") || strings.EqualFold(p, "config-api-key")
}

// GenerateFlag returns a pointer suitable for Record.Generate.
func GenerateFlag(generate bool) *bool {
	return &generate
}

// GenerateEnabled reports whether generation is enabled for the record field.
// A nil value defaults to true so legacy callers that omit Generate keep the historical behavior.
func GenerateEnabled(generate *bool) bool {
	if generate == nil {
		return true
	}
	return *generate
}

// WithEndpointClass stores a semantic endpoint class for usage records.
func WithEndpointClass(ctx context.Context, endpointClass string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	endpointClass = strings.TrimSpace(endpointClass)
	if endpointClass == "" {
		return ctx
	}
	endpointClass = truncateUTF8(endpointClass, 256)
	return context.WithValue(ctx, endpointClassContextKey{}, endpointClass)
}

// EndpointClassFromContext returns the semantic endpoint class stored in ctx.
func EndpointClassFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	endpointClass, _ := ctx.Value(endpointClassContextKey{}).(string)
	endpointClass = strings.TrimSpace(endpointClass)
	return truncateUTF8(endpointClass, 256)
}

// closeDoneLocked closes the bounded delivery completion channel once.
// Callers hold Manager.mu.
func (m *Manager) closeDoneLocked() {
	if m == nil {
		return
	}
	if m.closeDone == nil {
		m.closeDone = make(chan struct{})
	}
	select {
	case <-m.closeDone:
	default:
		close(m.closeDone)
	}
}
