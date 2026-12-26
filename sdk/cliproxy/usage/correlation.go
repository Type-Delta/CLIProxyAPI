package usage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	internallogging "github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
)

// RequestIDQuality identifies how a proxy request ID was assigned.
type RequestIDQuality string

const (
	RequestIDObserved  RequestIDQuality = "observed"
	RequestIDSynthetic RequestIDQuality = "synthetic"
)

type proxyRequestIDContextKey struct{}
type proxyRequestEventStateContextKey struct{}

// proxyRequestEventState is shared by every context derived from one inbound
// request, including execution contexts rebuilt on a fresh parent.
type proxyRequestEventState struct {
	recorded       atomic.Bool
	requestedModel atomic.Pointer[string]
}

var fallbackRequestIDCounter atomic.Uint64

// NewProxyRequestID returns a lowercase 128-bit identifier. The hashed fallback
// remains process-unique when the operating system random source is unavailable.
func NewProxyRequestID() string {
	var value [16]byte
	if _, errRead := rand.Read(value[:]); errRead == nil {
		return hex.EncodeToString(value[:])
	}

	var material [24]byte
	binary.BigEndian.PutUint64(material[0:8], uint64(time.Now().UnixNano()))
	binary.BigEndian.PutUint64(material[8:16], fallbackRequestIDCounter.Add(1))
	binary.BigEndian.PutUint64(material[16:24], uint64(os.Getpid()))
	sum := sha256.Sum256(material[:])
	return hex.EncodeToString(sum[:16])
}

// ValidProxyRequestID reports whether value is a lowercase 128-bit hex ID.
func ValidProxyRequestID(value string) bool {
	value = strings.TrimSpace(value)
	if len(value) != 32 {
		return false
	}
	for _, char := range value {
		if (char < '0' || char > '9') && (char < 'a' || char > 'f') {
			return false
		}
	}
	return true
}

// WithProxyRequestID stores a valid request ID in ctx. Invalid IDs are ignored.
func WithProxyRequestID(ctx context.Context, requestID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	requestID = strings.TrimSpace(requestID)
	if !ValidProxyRequestID(requestID) {
		return ctx
	}
	if _, ok := ctx.Value(proxyRequestEventStateContextKey{}).(*proxyRequestEventState); !ok {
		ctx = context.WithValue(ctx, proxyRequestEventStateContextKey{}, &proxyRequestEventState{})
	}
	return context.WithValue(ctx, proxyRequestIDContextKey{}, requestID)
}

// ProxyRequestIDFromContext returns the request ID stored in ctx.
func ProxyRequestIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	requestID, _ := ctx.Value(proxyRequestIDContextKey{}).(string)
	requestID = strings.TrimSpace(requestID)
	if !ValidProxyRequestID(requestID) {
		return ""
	}
	return requestID
}

// EnsureProxyRequestID returns a context with one observed request ID.
func EnsureProxyRequestID(ctx context.Context) (context.Context, string) {
	if ctx == nil {
		ctx = context.Background()
	}
	if requestID := ProxyRequestIDFromContext(ctx); requestID != "" {
		return ctx, requestID
	}
	requestID := NewProxyRequestID()
	return WithProxyRequestID(ctx, requestID), requestID
}

// InheritProxyRequest carries the proxy request ID and its shared event state
// from source into a context built on a fresh parent.
func InheritProxyRequest(ctx, source context.Context) context.Context {
	if source == nil {
		return ctx
	}
	requestID := ProxyRequestIDFromContext(source)
	if requestID == "" {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if state, ok := source.Value(proxyRequestEventStateContextKey{}).(*proxyRequestEventState); ok {
		ctx = context.WithValue(ctx, proxyRequestEventStateContextKey{}, state)
	}
	return WithProxyRequestID(ctx, requestID)
}

// NoteRequestedModel remembers the client-requested model for a failure that
// is recorded after the handler returns.
func NoteRequestedModel(ctx context.Context, model string) {
	if ctx == nil || model == "" {
		return
	}
	if state, ok := ctx.Value(proxyRequestEventStateContextKey{}).(*proxyRequestEventState); ok {
		state.requestedModel.Store(&model)
	}
}

// NotedRequestedModel returns the model stored by NoteRequestedModel.
func NotedRequestedModel(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if state, ok := ctx.Value(proxyRequestEventStateContextKey{}).(*proxyRequestEventState); ok {
		if model := state.requestedModel.Load(); model != nil {
			return *model
		}
	}
	return ""
}

// TryMarkProxyRequestRecorded reserves the single analytics event slot for one
// inbound proxy request. It is set before publication enters any asynchronous
// delivery queue, so a response-finalization fallback cannot race an executor.
func TryMarkProxyRequestRecorded(ctx context.Context) bool {
	if ctx == nil || ProxyRequestIDFromContext(ctx) == "" {
		return false
	}
	state, _ := ctx.Value(proxyRequestEventStateContextKey{}).(*proxyRequestEventState)
	if state == nil {
		return false
	}
	return state.recorded.CompareAndSwap(false, true)
}

// ProxyRequestRecorded reports whether an event slot has already been reserved.
func ProxyRequestRecorded(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	state, _ := ctx.Value(proxyRequestEventStateContextKey{}).(*proxyRequestEventState)
	return state != nil && state.recorded.Load()
}

// normalizeExecutionIDs fills the per-attempt execution ID and the inbound
// trace ID used by upstream usage plugins.
func normalizeExecutionIDs(ctx context.Context, record Record) Record {
	record.RequestID = strings.TrimSpace(record.RequestID)
	if record.RequestID == "" {
		if requestID := ExecutionRequestIDFromContext(ctx); requestID != "" {
			record.RequestID = requestID
		} else {
			record.RequestID = uuid.NewString()
		}
	}
	record.TraceID = strings.TrimSpace(record.TraceID)
	if record.TraceID == "" {
		if traceID := TraceIDFromContext(ctx); traceID != "" {
			record.TraceID = traceID
		} else if traceID = internallogging.GetRequestID(ctx); traceID != "" {
			record.TraceID = traceID
		}
	}
	return record
}

func normalizeRecordRequestID(ctx context.Context, record Record) Record {
	record.ProxyRequestID = strings.TrimSpace(record.ProxyRequestID)
	if ValidProxyRequestID(record.ProxyRequestID) {
		if record.RequestIDQuality != RequestIDSynthetic {
			record.RequestIDQuality = RequestIDObserved
		}
		return record
	}
	if requestID := ProxyRequestIDFromContext(ctx); requestID != "" {
		record.ProxyRequestID = requestID
		record.RequestIDQuality = RequestIDObserved
		return record
	}
	record.ProxyRequestID = NewProxyRequestID()
	record.RequestIDQuality = RequestIDSynthetic
	return record
}
