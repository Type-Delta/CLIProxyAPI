package api

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/httpwire"
	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
	"golang.org/x/time/rate"
)

const fallbackFailureBodyLimit = 4096

// Requests without a valid key share this budget, so a flood of them cannot
// crowd real attempts out of the analytics queue or fill its storage.
const (
	unauthenticatedFailuresPerSecond = 5
	unauthenticatedFailureBurst      = 100
)

// failedRequestRecorderMiddleware records one bounded, zero-token CPA event
// when an inference request fails before any executor publishes an attempt.
func failedRequestRecorderMiddleware(enabled func() bool) gin.HandlerFunc {
	if enabled == nil {
		enabled = func() bool { return false }
	}
	unauthenticated := rate.NewLimiter(unauthenticatedFailuresPerSecond, unauthenticatedFailureBurst)
	return func(c *gin.Context) {
		if !isInferenceFailureRoute(c) {
			c.Next()
			return
		}
		writer := &fallbackFailureWriter{ResponseWriter: c.Writer}
		c.Writer = writer
		c.Next()
		c.Writer = writer.ResponseWriter
		if !enabled() || writer.Status() < http.StatusBadRequest || writer.Status() == clienterror.StatusClientClosedRequest {
			return
		}
		ctx := c.Request.Context()
		if coreusage.ClientRequestCanceled(ctx) || ctx.Err() == context.Canceled || coreusage.ProxyRequestRecorded(ctx) {
			return
		}
		apiKey := strings.TrimSpace(c.GetString("userApiKey"))
		if apiKey == "" {
			if !unauthenticated.Allow() {
				return
			}
			apiKey = "unknown"
		}
		if !coreusage.TryMarkProxyRequestRecorded(ctx) {
			return
		}
		alias := boundedFailureString(coreusage.NotedRequestedModel(ctx), 128)
		body := writer.Body()
		if body == "" && len(c.Errors) > 0 {
			body = boundedFailureString(c.Errors.Last().Error(), fallbackFailureBodyLimit)
		}
		receivedAt := coreusage.RequestReceivedAtFromContext(ctx)
		if receivedAt.IsZero() {
			receivedAt = time.Now()
		}
		coreusage.PublishRecord(ctx, coreusage.Record{
			Provider:      "cpa",
			ExecutorType:  "cpa",
			Model:         "unknown",
			Alias:         alias,
			APIKey:        apiKey,
			EndpointClass: coreusage.EndpointClassFromContext(ctx),
			ClientMethod:  c.Request.Method,
			ClientPath:    c.Request.URL.Path,
			ReceivedAt:    receivedAt,
			RequestedAt:   receivedAt,
			Failed:        true,
			Outcome:       "failed",
			FailureHop:    "client_to_cpa",
			Fail: coreusage.Failure{
				StatusCode: writer.Status(),
				Body:       body,
				Code:       failureResponseCode(body),
			},
		})
	}
}

// isInferenceFailureRoute matches registered inference routes by template, so
// scans of unknown URLs, model lists, status polls and management are skipped.
func isInferenceFailureRoute(c *gin.Context) bool {
	route := c.FullPath()
	// Token counting is not inference and has no attempts in analytics.
	if strings.HasSuffix(route, "/count_tokens") || strings.HasSuffix(c.Request.URL.Path, ":countTokens") {
		return false
	}
	switch c.Request.Method {
	case http.MethodPost:
		for _, prefix := range []string{"/v1/", "/v1beta/", "/v1internal:", "/openai/v1/", "/backend-api/codex/", "/muse-code/"} {
			if strings.HasPrefix(route, prefix) {
				return true
			}
		}
	case http.MethodGet:
		// These upgrade to an inference WebSocket.
		return strings.HasSuffix(route, "/responses") || strings.HasPrefix(route, "/v1/realtime") || strings.HasPrefix(route, "/v1/live/")
	}
	return false
}

func boundedFailureString(value string, limit int) string {
	value = strings.TrimSpace(value)
	if limit <= 0 || len(value) <= limit {
		return value
	}
	value = value[:limit]
	for value != "" && !utf8.ValidString(value) {
		value = value[:len(value)-1]
	}
	return value
}

// fallbackFailureWriter keeps a bounded prefix of error responses only.
type fallbackFailureWriter struct {
	gin.ResponseWriter
	body bytes.Buffer
}

func (w *fallbackFailureWriter) Write(data []byte) (int, error) {
	n, err := w.ResponseWriter.Write(data)
	w.capture(data[:n])
	return n, err
}

func (w *fallbackFailureWriter) WriteString(data string) (int, error) {
	n, err := w.ResponseWriter.WriteString(data)
	if w.Status() >= http.StatusBadRequest {
		w.capture([]byte(data[:n]))
	}
	return n, err
}

// FlushError keeps client disconnects visible to streaming handlers.
func (w *fallbackFailureWriter) FlushError() error { return httpwire.FlushResponse(w.ResponseWriter) }

func (w *fallbackFailureWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *fallbackFailureWriter) Body() string { return w.body.String() }

func (w *fallbackFailureWriter) capture(data []byte) {
	if room := fallbackFailureBodyLimit - w.body.Len(); room > 0 && w.Status() >= http.StatusBadRequest {
		w.body.Write(data[:min(len(data), room)])
	}
}

func failureResponseCode(body string) string {
	if body == "" || !ojson.ValidBytes([]byte(body)) {
		return ""
	}
	for _, path := range []string{"error.code", "code", "error.type"} {
		value := ojson.GetBytesNoCopy([]byte(body), path)
		if value.Type == ojson.String {
			if code := boundedFailureString(value.String(), 96); code != "" {
				return code
			}
		}
	}
	return ""
}
