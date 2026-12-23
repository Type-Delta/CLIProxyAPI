package management

import (
	"fmt"
	"net/http"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

type claudeReferenceEvent struct {
	Status  string `json:"status"`
	Message string `json:"message,omitempty"`
}

// CaptureClaudeReference streams a forced private Claude Code reference capture to CPAMC.
func (h *Handler) CaptureClaudeReference(c *gin.Context) {
	h.captureOAuthReference(c, "Claude", func() (OAuthReferenceCaptureFunc, *config.Config) {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.claudeReferenceCapture, h.cfg
	})
}

// CaptureAntigravityReference streams a forced private Antigravity reference capture to CPAMC.
func (h *Handler) CaptureAntigravityReference(c *gin.Context) {
	h.captureOAuthReference(c, "Antigravity", func() (OAuthReferenceCaptureFunc, *config.Config) {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.antigravityReferenceCapture, h.cfg
	})
}

func (h *Handler) captureOAuthReference(c *gin.Context, provider string, resolve func() (OAuthReferenceCaptureFunc, *config.Config)) {
	capture, cfg := resolve()
	if capture == nil || cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": provider + " reference capture is unavailable"})
		return
	}
	if !h.referenceCaptureMu.TryLock() {
		c.JSON(http.StatusConflict, gin.H{"error": "An OAuth reference capture is already running"})
		return
	}
	defer h.referenceCaptureMu.Unlock()

	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-store")
	c.Header("X-Accel-Buffering", "no")
	writeEvent := func(status, message string) bool {
		payload, errMarshal := json.Marshal(claudeReferenceEvent{Status: status, Message: message})
		if errMarshal != nil {
			return false
		}
		if _, errWrite := fmt.Fprintf(c.Writer, "data: %s\n\n", payload); errWrite != nil {
			return false
		}
		c.Writer.Flush()
		return true
	}
	if !writeEvent("running", "Starting a forced "+provider+" reference capture") {
		return
	}
	if errCapture := capture(c.Request.Context(), cfg.CloneForRuntime(), func(message string) {
		writeEvent("running", message)
	}); errCapture != nil {
		writeEvent("error", errCapture.Error())
		return
	}
	writeEvent("complete", provider+" reference capture completed")
}
