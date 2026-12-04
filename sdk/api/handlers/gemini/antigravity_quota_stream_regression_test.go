package gemini

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
)

func TestAntigravityQuotaStreamErrorReachesGeminiClient(t *testing.T) {
	gin.SetMode(gin.TestMode)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "loadCodeAssist") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"paidTier":{"id":"tier-1","availableCredits":[{"creditType":"GOOGLE_ONE_AI","creditAmount":"25000","minimumCreditAmountForUsage":"50"}]}}`)
			return
		}
		if !strings.Contains(r.URL.Path, "streamGenerateContent") {
			t.Fatalf("path = %q, want streamGenerateContent", r.URL.Path)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"error\":{\"code\":429,\"message\":\"Individual quota reached. Resets in 99h58m34s.\",\"status\":\"RESOURCE_EXHAUSTED\",\"details\":[{\"@type\":\"type.googleapis.com/google.rpc.ErrorInfo\",\"reason\":\"QUOTA_EXHAUSTED\",\"metadata\":{\"quotaResetDelay\":\"99h58m34s\",\"quotaResetTimeStamp\":\"2026-12-08T06:10:54Z\"}}]}}\n\n")
	}))
	defer upstream.Close()

	model := "gemini-quota-stream-regression"
	manager := coreauth.NewManager(nil, nil, nil)
	manager.SetConfig(&config.Config{QuotaExceeded: config.QuotaExceeded{AntigravityCredits: true}})
	manager.RegisterExecutor(executor.NewAntigravityExecutor(&config.Config{QuotaExceeded: config.QuotaExceeded{AntigravityCredits: true}}))
	auth := &coreauth.Auth{
		ID:         "antigravity-quota-stream-regression",
		Provider:   "antigravity",
		Status:     coreauth.StatusActive,
		Metadata:   map[string]any{"access_token": "token", "project_id": "project", "expired": time.Now().Add(time.Hour).Format(time.RFC3339)},
		Attributes: map[string]string{"base_url": upstream.URL},
	}
	if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
		t.Fatal(errRegister)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewGeminiAPIHandler(base)
	router := gin.New()
	router.POST("/v1beta/models/*action", h.GeminiHandler)
	req := httptest.NewRequest(http.MethodPost, "/v1beta/models/"+model+":streamGenerateContent?alt=sse", strings.NewReader(`{"contents":[{"parts":[{"text":"hi"}]}]}`))
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusTooManyRequests && recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 429 before stream commitment or 200 after commitment; body=%s", recorder.Code, recorder.Body.String())
	}
	if !strings.Contains(recorder.Body.String(), "RESOURCE_EXHAUSTED") && !strings.Contains(recorder.Body.String(), "quota") {
		t.Fatalf("quota error missing from client response: %s", recorder.Body.String())
	}
	if got := recorder.Header().Get("Retry-After"); got == "" {
		t.Fatalf("Retry-After missing from client response: headers=%v body=%s", recorder.Header(), recorder.Body.String())
	}
}
