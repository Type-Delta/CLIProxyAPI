package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
)

func TestFailedRequestRecorderPublishesPreDispatchFailure(t *testing.T) {
	var mu sync.Mutex
	var records []coreusage.Record
	unregister, err := coreusage.RegisterSanitizerTapNamedPlugin("failure-recorder-test", usagePluginFunc(func(_ context.Context, record coreusage.Record) {
		mu.Lock()
		records = append(records, record)
		mu.Unlock()
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unregister(context.Background()) }()

	router := gin.New()
	router.Use(ProxyRequestIDMiddleware(), failedRequestRecorderMiddleware(func() bool { return true }))
	router.POST("/v1/chat/completions", func(c *gin.Context) {
		coreusage.NoteRequestedModel(c.Request.Context(), "client-model")
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": gin.H{"message": "invalid api key", "code": "invalid_api_key"}})
	})

	request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"client-model"}`))
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", response.Code)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(records) != 1 {
		t.Fatalf("records = %d, want one", len(records))
	}
	record := records[0]
	if record.Provider != "cpa" || record.ExecutorType != "cpa" || record.Model != "unknown" || record.Alias != "client-model" {
		t.Fatalf("record identity = %+v", record)
	}
	if record.Fail.StatusCode != http.StatusUnauthorized || record.Fail.Code != "invalid_api_key" || record.Fail.Body == "" || record.FailureHop != "client_to_cpa" || record.UpstreamStatusCode != 0 || record.Detail.TotalTokens != 0 {
		t.Fatalf("record failure = %+v", record)
	}
	if record.APIKey != "unknown" {
		t.Fatalf("API key = %q, want synthetic unknown", record.APIKey)
	}
}

func TestFailedRequestRecorderDoesNotDuplicateExecutorEvent(t *testing.T) {
	var count int
	unregister, err := coreusage.RegisterSanitizerTapNamedPlugin("failure-recorder-duplicate-test", usagePluginFunc(func(_ context.Context, _ coreusage.Record) { count++ }))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unregister(context.Background()) }()

	router := gin.New()
	router.Use(ProxyRequestIDMiddleware(), failedRequestRecorderMiddleware(func() bool { return true }))
	router.POST("/v1/responses", func(c *gin.Context) {
		coreusage.PublishRecord(c.Request.Context(), coreusage.Record{Provider: "openai", ExecutorType: "executor", Model: "gpt", APIKey: "known", RequestedAt: coreusage.RequestReceivedAtFromContext(c.Request.Context())})
		c.Status(http.StatusBadGateway)
	})
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/v1/responses", nil))
	if count != 1 {
		t.Fatalf("records = %d, want one executor event", count)
	}
}

func TestFailedRequestRecorderSkipsExcludedAndCanceledRequests(t *testing.T) {
	for _, tc := range []struct {
		name string
		path string
		ctx  func(context.Context) context.Context
	}{
		{name: "management", path: "/v8/management/analytics/query"},
		{name: "viewer", path: "/v0/analytics/viewer/session"},
		{name: "canceled", path: "/v1/chat/completions", ctx: func(ctx context.Context) context.Context {
			client, cancel := context.WithCancel(context.Background())
			cancel()
			return client
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			count := 0
			unregister, err := coreusage.RegisterSanitizerTapNamedPlugin("failure-recorder-excluded-"+tc.name, usagePluginFunc(func(_ context.Context, _ coreusage.Record) { count++ }))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = unregister(context.Background()) }()
			router := gin.New()
			router.Use(ProxyRequestIDMiddleware(), failedRequestRecorderMiddleware(func() bool { return true }))
			router.POST(tc.path, func(c *gin.Context) { c.Status(http.StatusBadRequest) })
			request := httptest.NewRequest(http.MethodPost, tc.path, nil)
			if tc.ctx != nil {
				request = request.WithContext(tc.ctx(request.Context()))
			}
			router.ServeHTTP(httptest.NewRecorder(), request)
			if count != 0 {
				t.Fatalf("records = %d, want zero", count)
			}
		})
	}
}

func TestFailedRequestRecorderDisabledAndBounded(t *testing.T) {
	count := 0
	unregister, err := coreusage.RegisterSanitizerTapNamedPlugin("failure-recorder-bounded-test", usagePluginFunc(func(_ context.Context, record coreusage.Record) {
		count++
		if len(record.Fail.Body) > fallbackFailureBodyLimit {
			t.Errorf("failure body length = %d, want <= %d", len(record.Fail.Body), fallbackFailureBodyLimit)
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unregister(context.Background()) }()

	for _, enabled := range []bool{false, true} {
		router := gin.New()
		router.Use(ProxyRequestIDMiddleware(), failedRequestRecorderMiddleware(func() bool { return enabled }))
		router.POST("/v1/chat/completions", func(c *gin.Context) {
			c.Set("userApiKey", "known")
			c.String(http.StatusBadRequest, strings.Repeat("x", fallbackFailureBodyLimit*4))
		})
		requests := 1
		if enabled {
			requests = 1000
		}
		for range requests {
			router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))
		}
	}
	if count != 1000 {
		t.Fatalf("records = %d, want 1000 enabled events", count)
	}
}

func TestFailedRequestRecorderStreamingErrorAfterHeadersDoesNotFallback(t *testing.T) {
	count := 0
	unregister, err := coreusage.RegisterSanitizerTapNamedPlugin("failure-recorder-stream-test", usagePluginFunc(func(_ context.Context, _ coreusage.Record) { count++ }))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unregister(context.Background()) }()

	router := gin.New()
	router.Use(ProxyRequestIDMiddleware(), failedRequestRecorderMiddleware(func() bool { return true }))
	router.POST("/v1/chat/completions", func(c *gin.Context) {
		c.Header("Content-Type", "text/event-stream")
		c.Writer.WriteHeader(http.StatusOK)
		c.Writer.Flush()
		_, _ = c.Writer.Write([]byte("data: partial\n\n"))
		_ = c.Error(context.Canceled)
	})
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))
	if response.Code != http.StatusOK || count != 0 {
		t.Fatalf("stream response = %d, records = %d, want 200/0", response.Code, count)
	}
}

type usagePluginFunc func(context.Context, coreusage.Record)

func (fn usagePluginFunc) HandleUsage(ctx context.Context, record coreusage.Record) { fn(ctx, record) }

func TestFailedRequestRecorderBoundsUnauthenticatedFloodAndUnknownRoutes(t *testing.T) {
	count, known := 0, 0
	unregister, err := coreusage.RegisterSanitizerTapNamedPlugin("failure-recorder-flood-test", usagePluginFunc(func(_ context.Context, record coreusage.Record) {
		count++
		if record.APIKey == "known" {
			known++
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unregister(context.Background()) }()
	router := gin.New()
	router.Use(ProxyRequestIDMiddleware(), failedRequestRecorderMiddleware(func() bool { return true }))
	router.POST("/v1/messages", func(c *gin.Context) { c.Status(http.StatusUnauthorized) })
	router.POST("/v1/responses", func(c *gin.Context) {
		c.Set("userApiKey", "known")
		c.Status(http.StatusBadRequest)
	})
	router.GET("/v1/models", func(c *gin.Context) { c.Status(http.StatusUnauthorized) })
	router.POST("/v1/messages/count_tokens", func(c *gin.Context) { c.Status(http.StatusUnauthorized) })
	router.POST("/v1beta/models/*action", func(c *gin.Context) { c.Status(http.StatusUnauthorized) })
	send := func(method, path string) {
		router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(method, path, nil))
	}
	send(http.MethodPost, "/scan/v1/messages")
	send(http.MethodGet, "/v1/models")
	send(http.MethodPost, "/v1/messages/count_tokens")
	send(http.MethodPost, "/v1beta/models/m:countTokens")
	if count != 0 {
		t.Fatalf("records = %d for unknown or model-list routes", count)
	}
	for range 5000 {
		send(http.MethodPost, "/v1/messages")
	}
	if count < unauthenticatedFailureBurst || count > 4*unauthenticatedFailureBurst {
		t.Fatalf("records = %d, want about %d", count, unauthenticatedFailureBurst)
	}
	send(http.MethodPost, "/v1/responses")
	if known != 1 {
		t.Fatalf("authenticated failure lost during flood: %d", known)
	}
}
