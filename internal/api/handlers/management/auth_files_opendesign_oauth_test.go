package management

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	opendesign "github.com/router-for-me/CLIProxyAPI/v8/internal/auth/opendesign"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestOpenDesignOAuthWorkspaceSelectionConfirmAndRemove(t *testing.T) {
	gin.SetMode(gin.TestMode)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/cli/device-authorizations":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"deviceId":"dev-1","userCode":"ABC123","status":"pending","deviceSecret":"sec-1","activationUrl":"https://open-design.ai/activate","pollIntervalSeconds":1}`))
		case "/api/v1/cli/device-authorizations/dev-1/token":
			_, _ = w.Write([]byte(`{"status":"approved","controlKeyId":"ck-1","controlKey":"vela_ctrl_secret","runtimeKey":"sk-amr-secret","user":{"id":"u-1","email":"owner@example.com","name":"Owner"}}`))
		case "/api/v1/me":
			_, _ = w.Write([]byte(`{"id":"u-1","email":"owner@example.com","name":"Owner","balanceUsd":"1.0000"}`))
		case "/api/v1/workspaces":
			_, _ = w.Write([]byte(`{"items":[
				{"workspaceId":"ws-opera","workspaceName":"Opera","workspaceType":"personal","isDefault":true,"role":"owner","lifecycleState":"active"},
				{"workspaceId":"ws-formula","workspaceName":"Formula","workspaceType":"team","role":"owner","lifecycleState":"active"},
				{"workspaceId":"ws-free","workspaceName":"Free","workspaceType":"team","role":"owner","lifecycleState":"active"},
				{"workspaceId":"ws-payg","workspaceName":"PayG","workspaceType":"team","role":"owner","lifecycleState":"active"}
			]}`))
		case "/api/v1/workspaces/ws-opera/billing/preflight":
			_, _ = w.Write([]byte(`{"workspaceId":"ws-opera","balanceUsd":"0.0000","funding":"coding_plan","fundingCheck":"available","codingPlan":{"eligible":true,"tier":"go","windows":[{"durationSeconds":18000,"usedCredits":"100","limitCredits":"50000","remainingCredits":"49900"}]}}`))
		case "/api/v1/workspaces/ws-formula/billing/preflight":
			_, _ = w.Write([]byte(`{"workspaceId":"ws-formula","balanceUsd":"1.0000","funding":"coding_plan","fundingCheck":"available","codingPlan":{"eligible":true,"tier":"go","windows":[{"durationSeconds":18000,"usedCredits":"0","limitCredits":"50000","remainingCredits":"50000"}]}}`))
		case "/api/v1/workspaces/ws-free/billing/preflight":
			_, _ = w.Write([]byte(`{"workspaceId":"ws-free","balanceUsd":"0.0000","funding":"gateway","fundingCheck":"insufficient","codingPlan":{"eligible":false,"tier":null,"windows":[]}}`))
		case "/api/v1/workspaces/ws-payg/billing/preflight":
			_, _ = w.Write([]byte(`{"workspaceId":"ws-payg","balanceUsd":"3.5000","funding":"gateway","fundingCheck":"available","codingPlan":{"eligible":false,"tier":null,"windows":[]}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	authDir := t.TempDir()
	cfg := &config.Config{AuthDir: authDir}
	mgr := coreauth.NewManager(nil, nil, nil)
	// Pre-populate a nested legacy file for owner's ws-opera AND a same-basename root file for Bob's ws-formula.
	nestedDir := filepath.Join(authDir, "nested")
	if err := os.MkdirAll(nestedDir, 0o700); err != nil {
		t.Fatal(err)
	}
	legacyName := "legacy"
	nestedLegacyPath := filepath.Join(nestedDir, legacyName)
	nestedSiblingJSONPath := filepath.Join(nestedDir, legacyName+".json")
	rootOtherPath := filepath.Join(authDir, legacyName+".json")
	if err := os.WriteFile(nestedLegacyPath, []byte(`{"type":"opendesign","workspace_id":"ws-opera","email":"owner@example.com","user_id":"u-1"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(nestedSiblingJSONPath, []byte(`{"type":"opendesign","workspace_id":"ws-other","email":"sibling@example.com","user_id":"u-sib"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(rootOtherPath, []byte(`{"type":"opendesign","workspace_id":"ws-formula","email":"bob@example.com","user_id":"u-bob"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	_, _ = mgr.Register(t.Context(), &coreauth.Auth{
		ID:         filepath.Join("nested", legacyName),
		FileName:   legacyName,
		Provider:   "opendesign",
		Metadata:   map[string]any{"workspace_id": "ws-opera", "email": "owner@example.com", "user_id": "u-1"},
		Attributes: map[string]string{"workspace_id": "ws-opera", "path": nestedLegacyPath},
	})
	_, _ = mgr.Register(t.Context(), &coreauth.Auth{
		ID:         legacyName,
		FileName:   legacyName,
		Provider:   "opendesign",
		Metadata:   map[string]any{"workspace_id": "ws-formula", "email": "bob@example.com", "user_id": "u-bob"},
		Attributes: map[string]string{"workspace_id": "ws-formula", "path": rootOtherPath},
	})
	h := NewHandler(cfg, filepath.Join(authDir, "config.yaml"), mgr)

	client := opendesign.NewClientWithHTTPClient(upstream.Client(), upstream.URL+"/api/v1")
	state := "od-state-deterministic-1"
	RegisterOAuthSessionWithProxy(state, opendesign.Provider, "")
	t.Cleanup(func() { CancelOAuthSession(state) })
	h.completeOpenDesignOAuth(t.Context(), state, "", &opendesign.DeviceAuthorization{DeviceID: "dev-1", DeviceSecret: "sec-1"}, client)

	router := gin.New()
	router.GET("/v8/management/oauth/status", h.GetAuthStatus)
	router.POST("/v8/management/oauth/opendesign/confirm", h.ConfirmOpenDesignWorkspaces)
	router.DELETE("/v8/management/oauth/session", h.CancelAuthSession)

	// 1. Status immediately reports select_workspace with no secrets leaked.
	sRec := httptest.NewRecorder()
	sReq := httptest.NewRequest(http.MethodGet, "/v8/management/oauth/status?state="+state, nil)
	router.ServeHTTP(sRec, sReq)
	statusBody := sRec.Body.String()
	var statusResp struct {
		Status     string                      `json:"status"`
		Email      string                      `json:"email"`
		Workspaces []openDesignWorkspaceOption `json:"workspaces"`
	}
	if err := json.Unmarshal(sRec.Body.Bytes(), &statusResp); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if statusResp.Status != "select_workspace" {
		t.Fatalf("status = %q (body=%s), want select_workspace", statusResp.Status, statusBody)
	}
	if strings.Contains(statusBody, "vela_ctrl_secret") || strings.Contains(statusBody, "sk-amr-secret") {
		t.Fatalf("status response leaked OpenDesign secrets: %s", statusBody)
	}
	if len(statusResp.Workspaces) != 3 {
		t.Fatalf("got %d eligible workspaces, want 3", len(statusResp.Workspaces))
	}
	if !statusResp.Workspaces[0].AlreadyAdded || statusResp.Workspaces[0].WorkspaceID != "ws-opera" {
		t.Fatalf("expected ws-opera first with already_added=true, got %+v", statusResp.Workspaces[0])
	}
	// Bob's credential on shared ws-formula must NOT mark ws-formula as already_added for Owner.
	for _, ws := range statusResp.Workspaces {
		if ws.WorkspaceID == "ws-formula" && ws.AlreadyAdded {
			t.Fatalf("shared workspace ws-formula was wrongly marked already_added from another account")
		}
	}

	// 2. Reject omitted or null workspace_ids without deleting anything.
	for _, body := range []string{`{"state":"` + state + `"}`, `{"state":"` + state + `","workspace_ids":null}`} {
		nullRec := httptest.NewRecorder()
		nullReq := httptest.NewRequest(http.MethodPost, "/v8/management/oauth/opendesign/confirm", bytes.NewBufferString(body))
		nullReq.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(nullRec, nullReq)
		if nullRec.Code != http.StatusBadRequest {
			t.Fatalf("payload %s confirm status=%d, want 400", body, nullRec.Code)
		}
	}

	// 3. Reject unknown workspace ID.
	badRec := httptest.NewRecorder()
	badReq := httptest.NewRequest(http.MethodPost, "/v8/management/oauth/opendesign/confirm", bytes.NewBufferString(`{"state":"`+state+`","workspace_ids":["ws-free"]}`))
	badReq.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("unknown workspace confirm status=%d, want 400", badRec.Code)
	}

	// 4. Confirm Formula + PayG while deselecting already-added Opera -> saves 2, removes nested legacy Opera file, and keeps Bob's root legacy.json untouched!
	confirmRec := httptest.NewRecorder()
	confirmReq := httptest.NewRequest(http.MethodPost, "/v8/management/oauth/opendesign/confirm", bytes.NewBufferString(`{"state":"`+state+`","workspace_ids":["ws-formula","ws-payg"]}`))
	confirmReq.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(confirmRec, confirmReq)
	if confirmRec.Code != http.StatusOK {
		t.Fatalf("confirm status=%d body=%s", confirmRec.Code, confirmRec.Body.String())
	}
	var confirmResp struct {
		Status       string   `json:"status"`
		Saved        []string `json:"saved"`
		Removed      []string `json:"removed"`
		Count        int      `json:"count"`
		RemovedCount int      `json:"removed_count"`
	}
	if err := json.Unmarshal(confirmRec.Body.Bytes(), &confirmResp); err != nil {
		t.Fatalf("decode confirm: %v", err)
	}
	if confirmResp.Count != 2 || confirmResp.RemovedCount != 1 {
		t.Fatalf("confirm response = %+v, want count=2 removed_count=1", confirmResp)
	}
	if _, err := os.Stat(nestedLegacyPath); !os.IsNotExist(err) {
		t.Fatalf("expected deselected nested legacy file %s to be removed, stat err=%v", nestedLegacyPath, err)
	}
	if _, ok := mgr.GetByID(filepath.Join("nested", legacyName)); ok {
		t.Fatalf("expected removed credential to be evicted from in-memory authManager immediately")
	}
	if _, err := os.Stat(nestedSiblingJSONPath); err != nil {
		t.Fatalf("expected extensionless delete not to touch sibling .json file %s, stat err=%v", nestedSiblingJSONPath, err)
	}
	if _, err := os.Stat(rootOtherPath); err != nil {
		t.Fatalf("expected Bob's root file %s to remain untouched, stat err=%v", rootOtherPath, err)
	}

	// 4. Subsequent status poll reports ok and clears OpenDesign keys from session.
	finalRec := httptest.NewRecorder()
	finalReq := httptest.NewRequest(http.MethodGet, "/v8/management/oauth/status?state="+state, nil)
	router.ServeHTTP(finalRec, finalReq)
	if !strings.Contains(finalRec.Body.String(), `"status":"ok"`) {
		t.Fatalf("final status = %s, want ok", finalRec.Body.String())
	}
	if sess, ok := oauthSessions.Get(state); ok && sess.OpenDesign != nil {
		t.Fatalf("expected completed session to wipe OpenDesign keys")
	}
}

func TestOpenDesignTargetedRecoveryRejectsInaccessibleWorkspace(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/cli/device-authorizations/dev-2/token":
			_, _ = w.Write([]byte(`{"status":"approved","controlKey":"vela_ctrl_wrong","runtimeKey":"sk-amr-wrong","user":{"id":"u-2","email":"other@example.com"}}`))
		case "/api/v1/me":
			_, _ = w.Write([]byte(`{"id":"u-2","email":"other@example.com"}`))
		case "/api/v1/workspaces":
			_, _ = w.Write([]byte(`{"items":[{"workspaceId":"ws-other","workspaceName":"Other","lifecycleState":"active"}]}`))
		default:
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	defer upstream.Close()

	authDir := t.TempDir()
	cfg := &config.Config{AuthDir: authDir}
	mgr := coreauth.NewManager(nil, nil, nil)
	h := NewHandler(cfg, filepath.Join(authDir, "config.yaml"), mgr)
	client := opendesign.NewClientWithHTTPClient(upstream.Client(), upstream.URL+"/api/v1")

	state := "od-target-reject-1"
	RegisterOAuthSessionWithProxy(state, opendesign.Provider, "")
	SetOAuthSessionTarget(state, oauthRecoveryTarget{
		AuthID:      "opendesign-target.json",
		Provider:    "opendesign",
		WorkspaceID: "ws-protected",
	})
	t.Cleanup(func() { CancelOAuthSession(state) })

	h.completeOpenDesignOAuth(t.Context(), state, "", &opendesign.DeviceAuthorization{DeviceID: "dev-2", DeviceSecret: "sec-2"}, client)
	sess, ok := oauthSessions.Get(state)
	if !ok || sess.Status == "" || sess.Completed || sess.OpenDesign != nil {
		t.Fatalf("expected error session without overwriting target, got %+v", sess)
	}
}
