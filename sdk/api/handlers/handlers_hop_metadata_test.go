package handlers

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/interfaces"
	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
)

// Handlers build their execution context on context.Background(), so the
// correlation values assigned by the request middleware must be carried over
// explicitly; otherwise analytics record every endpoint as unknown.
func TestGetContextWithCancelInheritsUsageCorrelation(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ginCtx, _ := gin.CreateTestContext(httptest.NewRecorder())
	ginCtx.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions?stream=true", nil)
	receivedAt := time.Date(2026, 9, 9, 1, 2, 3, 0, time.UTC)
	requestCtx := coreusage.WithProxyRequestID(ginCtx.Request.Context(), "d1371f43e6b8362d05d7567ed5fcc2ad")
	requestCtx = coreusage.WithEndpointClass(requestCtx, "chat_completions")
	requestCtx = coreusage.WithRequestReceivedAt(requestCtx, receivedAt)
	requestCtx = coreusage.WithClientRequestLine(requestCtx, http.MethodPost, "/v1/chat/completions")
	ginCtx.Request = ginCtx.Request.WithContext(requestCtx)

	handler := &BaseAPIHandler{Cfg: &config.SDKConfig{}}
	ctx, cancel := handler.GetContextWithCancel(nil, ginCtx, context.Background())
	defer cancel()

	if got := coreusage.ProxyRequestIDFromContext(ctx); got != "d1371f43e6b8362d05d7567ed5fcc2ad" {
		t.Fatalf("proxy request ID = %q", got)
	}
	if got := coreusage.EndpointClassFromContext(ctx); got != "chat_completions" {
		t.Fatalf("endpoint class = %q", got)
	}
	coreusage.ObserveRequestRouting(requestCtx, receivedAt.Add(12*time.Millisecond))
	if got := coreusage.ObserveRequestRouting(ctx, receivedAt.Add(time.Hour)); got == nil || *got != 12*time.Millisecond {
		t.Fatalf("routing observation not shared: %v", got)
	}
	if got := coreusage.RequestReceivedAtFromContext(ctx); !got.Equal(receivedAt) {
		t.Fatalf("received at = %v", got)
	}
	if method, path := coreusage.ClientRequestLineFromContext(ctx); method != http.MethodPost || path != "/v1/chat/completions" {
		t.Fatalf("request line = %q %q", method, path)
	}
}

func TestGetContextWithCancelPublishesProxyResponse(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var observed []coreusage.ProxyResponse
	coreusage.SetProxyResponseObserver(func(response coreusage.ProxyResponse) {
		observed = append(observed, response)
	})
	defer coreusage.SetProxyResponseObserver(nil)

	newContext := func(status int) (APIHandlerCancelFunc, *gin.Context) {
		recorder := httptest.NewRecorder()
		ginCtx, _ := gin.CreateTestContext(recorder)
		ginCtx.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		ginCtx.Request = ginCtx.Request.WithContext(coreusage.WithProxyRequestID(ginCtx.Request.Context(), "d1371f43e6b8362d05d7567ed5fcc2ad"))
		handler := &BaseAPIHandler{Cfg: &config.SDKConfig{}}
		_, cancel := handler.GetContextWithCancel(nil, ginCtx, context.Background())
		ginCtx.Status(status)
		return cancel, ginCtx
	}

	cancel, _ := newContext(http.StatusOK)
	cancel(nil)
	cancel, _ = newContext(http.StatusTooManyRequests)
	cancel(&interfaces.ErrorMessage{StatusCode: http.StatusTooManyRequests, Error: errors.New("rate limited")})
	cancel, _ = newContext(http.StatusBadGateway)
	cancel(errors.New("upstream closed"))

	if len(observed) != 3 {
		t.Fatalf("observed %d responses, want 3", len(observed))
	}
	if observed[0].StatusCode != http.StatusOK || observed[0].Error != "" {
		t.Fatalf("success response = %+v", observed[0])
	}
	if observed[1].StatusCode != http.StatusTooManyRequests || observed[1].Error != "rate limited" {
		t.Fatalf("error message response = %+v", observed[1])
	}
	if observed[2].Error != "upstream closed" || observed[2].RespondedAt.IsZero() {
		t.Fatalf("error response = %+v", observed[2])
	}
	for _, response := range observed {
		if response.ProxyRequestID != "d1371f43e6b8362d05d7567ed5fcc2ad" {
			t.Fatalf("proxy request ID = %q", response.ProxyRequestID)
		}
	}
}

func TestExecutionCleanupDoesNotCancelOriginalClientContext(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ginCtx, _ := gin.CreateTestContext(httptest.NewRecorder())
	client, cancelClient := context.WithCancel(context.Background())
	defer cancelClient()
	ginCtx.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(client)
	handler := &BaseAPIHandler{Cfg: &config.SDKConfig{}}
	execution, cancel := handler.GetContextWithCancel(nil, ginCtx, context.Background())
	cancel()
	if coreusage.ClientRequestCanceled(execution) {
		t.Fatal("execution cleanup reported a client disconnect")
	}
	cancelClient()
	if coreusage.ClientRequestCanceled(execution) {
		t.Fatal("later request closure replaced the internal cleanup cause")
	}
}

func TestRequestContextParentKeepsClientCancellationCause(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ginCtx, _ := gin.CreateTestContext(httptest.NewRecorder())
	client, closeClient := context.WithCancel(context.Background())
	defer closeClient()
	ginCtx.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(client)
	handler := &BaseAPIHandler{Cfg: &config.SDKConfig{}}
	execution, cancel := handler.GetContextWithCancel(nil, ginCtx, client)
	defer cancel()
	closeClient()
	<-execution.Done()
	if !coreusage.ClientRequestCanceled(execution) {
		t.Fatalf("client cancellation was lost: %v", execution.Err())
	}
}

func TestHandlerCancelImmediatelyAfterClientDisconnectPreservesClientCause(t *testing.T) {
	gin.SetMode(gin.TestMode)
	handler := &BaseAPIHandler{Cfg: &config.SDKConfig{}}
	for i := 0; i < 500; i++ {
		ginCtx, _ := gin.CreateTestContext(httptest.NewRecorder())
		client, closeClient := context.WithCancel(context.Background())
		ginCtx.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil).WithContext(client)
		execution, cancel := handler.GetContextWithCancel(nil, ginCtx, context.Background())
		// Mimics select { case <-c.Request.Context().Done(): cancel(c.Request.Context().Err()) }.
		closeClient()
		cancel(client.Err())
		if !coreusage.ClientRequestCanceled(execution) {
			t.Fatalf("iteration %d: handler cancel beat AfterFunc and recorded internal cancellation (cause=%v)", i, context.Cause(execution))
		}
	}
}
