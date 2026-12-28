package management

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/timeline"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestTimelineHTTPValidationETagAndManualCRUD(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	h := NewHandler(&config.Config{Analytics: config.AnalyticsConfig{Enabled: true}}, configPath, nil)
	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	service, err := timeline.New(timeline.Options{
		Path: filepath.Join(filepath.Dir(configPath), "timeline.json"), Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	h.timeline = service
	engine := gin.New()
	engine.GET("/timeline", h.GetTimeline)
	engine.GET("/timeline/index", h.GetTimelineIndex)
	engine.GET("/timeline/events/:id", h.GetTimelineEvent)
	engine.POST("/timeline/events", h.PostTimelineEvent)
	engine.PUT("/timeline/events/:id", h.PutTimelineEvent)
	engine.DELETE("/timeline/events/:id", h.DeleteTimelineEvent)
	engine.GET("/capabilities", h.GetCapabilities)
	request := func(method, path, body, etag string, status int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if etag != "" {
			req.Header.Set("If-None-Match", etag)
		}
		res := httptest.NewRecorder()
		engine.ServeHTTP(res, req)
		if res.Code != status {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, res.Code, status, res.Body)
		}
		return res
	}
	valid := `{"kind":"other.note","precision":"day","severity":"info","start":"2026-11-18T23:00:00-05:00","title":"Deploy note","links":[{"url":"https://example.invalid/change","label":"Details"}],"subject":{"models":["one"]}}`
	for _, invalid := range []string{
		`{}`, valid + valid, strings.Replace(valid, "other.note", "cpa.restarted", 1),
		strings.Replace(valid, "https://", "javascript://", 1), strings.Replace(valid, "2026-11", "2028-11", 1),
		strings.Replace(valid, "precision", "unknown", 1), strings.Replace(valid, "day", "noticed", 1),
		strings.Replace(valid, "2026-11-18", "not-a-date", 1),
		strings.Replace(valid, `"one"`, `"`+strings.Repeat("x", 32<<10)+`"`, 1),
	} {
		request(http.MethodPost, "/timeline/events", invalid, "", http.StatusBadRequest)
	}
	for _, invalid := range []string{
		"limit=501", "unknown=1", "model=", "order=up", "cursor=invalid", "start=oops",
		"start=2026-11-20T13:00:00Z&end=2026-11-20T12:00:00Z", "class=unknown", "q=1&q=2",
	} {
		request(http.MethodGet, "/timeline?"+invalid, "", "", http.StatusBadRequest)
	}
	initial := make(map[string]string)
	for _, endpoint := range []string{"/timeline", "/timeline/index"} {
		res := request(http.MethodGet, endpoint, "", "", http.StatusOK)
		initial[endpoint] = res.Header().Get("ETag")
		if initial[endpoint] == "" {
			t.Fatalf("missing ETag on %s", endpoint)
		}
		request(http.MethodGet, endpoint, "", strings.TrimPrefix(initial[endpoint], "W/"), http.StatusNotModified)
	}
	res := request(http.MethodPost, "/timeline/events", valid, "", http.StatusCreated)
	var event timeline.Event
	if err := json.Unmarshal(res.Body.Bytes(), &event); err != nil ||
		event.ID == "" || event.Origin != timeline.OriginManual || event.Class != timeline.ClassOther ||
		!event.Start.Equal(time.Date(2026, 11, 19, 0, 0, 0, 0, time.UTC)) || !event.UpdatedAt.Equal(now) {
		t.Fatalf("created event=%+v, err=%v", event, err)
	}
	for endpoint, stale := range initial {
		res := request(http.MethodGet, endpoint, "", stale, http.StatusOK)
		etag := res.Header().Get("ETag")
		if etag == stale || etag == "" {
			t.Fatalf("stale ETag on %s: %s", endpoint, etag)
		}
		request(http.MethodGet, endpoint, "", etag, http.StatusNotModified)
	}
	eventPath := "/timeline/events/" + event.ID
	request(http.MethodGet, eventPath, "", "", http.StatusOK)
	request(http.MethodPut, eventPath, strings.Replace(valid, "Deploy note", "Updated note", 1), "", http.StatusOK)
	request(http.MethodDelete, eventPath, "", "", http.StatusNoContent)
	request(http.MethodGet, eventPath, "", "", http.StatusNotFound)
	if err := service.Journal().Put(timeline.Event{
		ID: "automatic", Kind: timeline.KindRestarted, Class: timeline.ClassCPA, Origin: timeline.OriginAutomatic, Start: now,
	}); err != nil {
		t.Fatal(err)
	}
	request(http.MethodPut, "/timeline/events/automatic", valid, "", http.StatusConflict)
	request(http.MethodDelete, "/timeline/events/automatic", "", "", http.StatusConflict)
	if res := request(http.MethodGet, "/capabilities", "", "", http.StatusOK); !strings.Contains(res.Body.String(), `"timeline_v1":true`) {
		t.Fatalf("timeline capability missing: %s", res.Body)
	}
	h.SetConfig(&config.Config{})
	request(http.MethodGet, "/timeline", "", "", http.StatusNotFound)
	request(http.MethodPost, "/timeline/events", valid, "", http.StatusNotFound)
}

func TestTimelineCredentialSnapshotSkipsConnectionCredentials(t *testing.T) {
	manager := coreauth.NewManager(nil, nil, nil)
	h := NewHandler(&config.Config{}, "", manager)
	for _, auth := range []*coreauth.Auth{
		{ID: "connection", Provider: "gemini", Attributes: map[string]string{coreauth.AttributeRuntimeOnly: "true"}},
		{ID: "plugin-connection", Provider: "codex", Attributes: map[string]string{coreauth.AttributeSourceBackend: coreauth.AuthSourceMemory}},
		{ID: "file", FileName: "/credentials/auth.json", Provider: "codex", Disabled: true},
	} {
		if _, err := manager.Register(t.Context(), auth); err != nil {
			t.Fatal(err)
		}
	}
	got := h.timelineCredentials()
	if len(got) != 1 || got[0].Label != "auth.json" || got[0].Provider != "codex" || !got[0].Disabled {
		t.Fatalf("local credential snapshot=%+v", got)
	}
}
