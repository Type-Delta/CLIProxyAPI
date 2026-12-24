package management

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	antigravityauth "github.com/router-for-me/CLIProxyAPI/v8/internal/auth/antigravity"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestPatchAuthFilePrefixMatchesFileLoading(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for input, want := range map[string]string{" /team/ ": "team", "a/b": ""} {
		manager := coreauth.NewManager(nil, nil, nil)
		if _, err := manager.Register(context.Background(), &coreauth.Auth{ID: "a.json", FileName: "a.json", Provider: "codex", Attributes: map[string]string{"path": "a.json"}, Metadata: map[string]any{"type": "codex"}}); err != nil {
			t.Fatal(err)
		}
		h := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: t.TempDir()}, manager)
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest(http.MethodPatch, "/", strings.NewReader(`{"name":"a.json","prefix":"`+input+`"}`))
		c.Set(ConfigV8ContextKey, true)
		h.PatchAuthFileFields(c)
		if auth, _ := manager.GetByID("a.json"); auth.Prefix != want {
			t.Errorf("prefix %q stored as %q, want %q (status %d)", input, auth.Prefix, want, recorder.Code)
		}
	}
}

func TestQuotaReserveProbeRefreshesUnifiedAntigravityWithItsClient(t *testing.T) {
	var clientID string
	tokens := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clientID = r.FormValue("client_id")
		_, _ = io.WriteString(w, `{"access_token":"fresh","expires_in":3600}`)
	}))
	defer tokens.Close()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer upstream.Close()
	previous := antigravityOAuthTokenURL
	antigravityOAuthTokenURL = tokens.URL
	defer func() { antigravityOAuthTokenURL = previous }()

	manager := coreauth.NewManager(nil, nil, nil)
	auth, err := manager.Register(context.Background(), &coreauth.Auth{ID: "ag.json", Provider: "antigravity", Metadata: map[string]any{
		"type": "antigravity", "oauth_client": "unified", "refresh_token": "r", "access_token": "stale", "expired": "2020-01-01T00:00:00Z", "project_id": "p",
	}})
	if err != nil {
		t.Fatal(err)
	}
	h := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: t.TempDir()}, manager)
	if _, err = h.quotaReserveRequest(context.Background(), auth, http.MethodPost, upstream.URL, map[string]string{"Authorization": "Bearer $TOKEN$"}, "{}"); err != nil {
		t.Fatal(err)
	}
	if clientID != antigravityauth.UnifiedClientID {
		t.Fatalf("refresh used client %q", clientID)
	}
}
