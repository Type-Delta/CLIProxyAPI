package management

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

func TestCaptureClaudeReferenceStreamsProgress(t *testing.T) {
	gin.SetMode(gin.TestMode)
	h := NewHandlerWithoutConfigFilePath(&config.Config{}, nil)
	h.SetClaudeReferenceCapture(func(_ context.Context, _ *config.Config, progress func(string)) error {
		progress("Checking the official Claude Code release")
		progress("Capturing the private OAuth request profile")
		return nil
	})
	router := gin.New()
	router.POST("/claude-reference/capture", h.CaptureClaudeReference)

	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/claude-reference/capture", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	body := recorder.Body.String()
	for _, want := range []string{
		`"status":"running"`,
		`Checking the official Claude Code release`,
		`Capturing the private OAuth request profile`,
		`"status":"complete"`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("body %q does not contain %q", body, want)
		}
	}
}

func TestCaptureClaudeReferenceRejectsConcurrentCapture(t *testing.T) {
	h := NewHandlerWithoutConfigFilePath(&config.Config{}, nil)
	h.referenceCaptureMu.Lock()
	defer h.referenceCaptureMu.Unlock()
	h.SetClaudeReferenceCapture(func(_ context.Context, _ *config.Config, _ func(string)) error { return nil })
	router := gin.New()
	router.POST("/claude-reference/capture", h.CaptureClaudeReference)
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/claude-reference/capture", nil))
	if recorder.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409: %s", recorder.Code, recorder.Body.String())
	}
}

func TestCaptureAntigravityReferenceStreamsProgress(t *testing.T) {
	gin.SetMode(gin.TestMode)
	h := NewHandlerWithoutConfigFilePath(&config.Config{}, nil)
	h.SetAntigravityReferenceCapture(func(_ context.Context, _ *config.Config, progress func(string)) error {
		progress("Checking the official Antigravity release")
		return nil
	})
	router := gin.New()
	router.POST("/antigravity-reference/capture", h.CaptureAntigravityReference)
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/antigravity-reference/capture", nil))
	if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), "Antigravity reference capture completed") {
		t.Fatalf("status=%d body=%q", recorder.Code, recorder.Body.String())
	}
}
