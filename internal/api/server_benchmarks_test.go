package api

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/MoeForge/moego/json"
	proxyconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
)

func TestBenchmarkRunnerFlow(t *testing.T) {
	const managementKey = "benchmark-management-key"
	t.Setenv("MANAGEMENT_PASSWORD", managementKey)
	server := newTestServerWithConfig(t, &proxyconfig.Config{SDKConfig: sdkconfig.SDKConfig{
		APIKeys: []proxyconfig.APIKeyEntry{{Key: "test-key"}}}})
	if err := os.WriteFile(server.configFilePath, []byte("access:\n  api-keys:\n    - \"test-key\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	server.handlers.AuthManager.RegisterExecutor(new(videoRouteExecutor))
	credential := &auth.Auth{ID: "benchmark-test", Provider: "codex", Status: auth.StatusActive, Attributes: map[string]string{"api_key": "fixture"}}
	if _, err := server.handlers.AuthManager.Register(t.Context(), credential); err != nil {
		t.Fatal(err)
	}
	registry.GetGlobalRegistry().RegisterClient(credential.ID, "codex", []*registry.ModelInfo{{ID: "gpt-6.2-sol"}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(credential.ID) })
	call := func(method, path, token, body string) *httptest.ResponseRecorder {
		t.Helper()
		request := httptest.NewRequest(method, path, strings.NewReader(body))
		request.Header.Set("Authorization", "Bearer "+token)
		recorder := httptest.NewRecorder()
		server.engine.ServeHTTP(recorder, request)
		return recorder
	}
	decode := func(recorder *httptest.ResponseRecorder, target any) {
		t.Helper()
		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d: %s", recorder.Code, recorder.Body)
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), target); err != nil {
			t.Fatal(err)
		}
	}
	const base = "/v8/management/analytics/benchmarks"
	settings := `{"models":[{"model":"gpt-6.2-sol","efforts":["high"]}],"interval_days":7,"start_time":"02:00","time_zone":"UTC","task_count":1,"repeats":1,"concurrency":1,"drop_percent":30}`

	if got := call(http.MethodPut, base+"/settings", managementKey, strings.Replace(settings, "high", "huge", 1)); got.Code != http.StatusBadRequest {
		t.Fatalf("invalid settings = %d", got.Code)
	}
	var status struct {
		Key struct {
			ID      string `json:"id"`
			Present bool   `json:"present"`
		} `json:"key"`
	}
	decode(call(http.MethodPut, base+"/settings", managementKey, settings), &status)
	if !status.Key.Present || status.Key.ID != proxyconfig.APIKeyID(proxyconfig.BenchmarkAPIKey) {
		t.Fatalf("key = %+v", status.Key)
	}
	var paired struct {
		Token string `json:"token"`
	}
	decode(call(http.MethodPost, base+"/runner-token", managementKey, `{}`), &paired)

	poll := `{"host":"box","version":"1","suite_revision":"rev","cases":["a"],"running":[],"free_slots":1}`
	for _, token := range []string{"", "test-key", managementKey} {
		if got := call(http.MethodPost, "/v8/benchmark-runner/poll", token, poll); got.Code != http.StatusUnauthorized {
			t.Fatalf("runner route accepted %q: %d", token, got.Code)
		}
	}
	if got := call(http.MethodGet, base, paired.Token, ""); got.Code == http.StatusOK {
		t.Fatal("the runner token reached a management route")
	}
	if got := call(http.MethodPost, "/v8/benchmark-runner/poll", paired.Token, poll); got.Code != http.StatusOK {
		t.Fatalf("poll = %d", got.Code)
	}
	if got := call(http.MethodPost, base+"/run", managementKey, `{"target_ids":["missing"]}`); got.Code != http.StatusBadRequest {
		t.Fatalf("unknown target = %d", got.Code)
	}
	if got := call(http.MethodPost, base+"/run", managementKey, `{}`); got.Code != http.StatusOK {
		t.Fatalf("run = %d: %s", got.Code, got.Body)
	}
	if got := call(http.MethodPost, base+"/run", managementKey, `{}`); got.Code != http.StatusConflict {
		t.Fatalf("second run = %d", got.Code)
	}
	var work struct {
		Key string `json:"key"`
	}
	decode(call(http.MethodPost, "/v8/benchmark-runner/poll", paired.Token, poll), &work)
	models := func(token string) int { return call(http.MethodGet, "/v1/models", token, "").Code }
	if models(work.Key) != http.StatusOK || models(proxyconfig.BenchmarkAPIKey) != http.StatusUnauthorized || models(paired.Token) != http.StatusUnauthorized {
		t.Fatal("only the temporary value may authenticate as the benchmark key")
	}
	if got := call(http.MethodPost, base+"/cancel", managementKey, `{}`); got.Code != http.StatusOK || models(work.Key) != http.StatusUnauthorized {
		t.Fatalf("cancel = %d and the key still works = %v", got.Code, models(work.Key) == http.StatusOK)
	}

	// Limited to a provider without credentials, the same model must not be handed out.
	limited := strings.Replace(settings, `"efforts"`, `"providers":["claude"],"efforts"`, 1)
	if got := call(http.MethodPut, base+"/settings", managementKey, limited); got.Code != http.StatusOK {
		t.Fatalf("limited settings = %d", got.Code)
	}
	if got := call(http.MethodPost, base+"/run", managementKey, `{}`); got.Code != http.StatusOK {
		t.Fatalf("limited run = %d: %s", got.Code, got.Body)
	}
	var blocked struct {
		Key         string `json:"key"`
		Assignments []any  `json:"assignments"`
	}
	decode(call(http.MethodPost, "/v8/benchmark-runner/poll", paired.Token, poll), &blocked)
	if blocked.Key != "" || len(blocked.Assignments) != 0 {
		t.Fatalf("a model without a usable credential was assigned: %+v", blocked)
	}

	edit := func(body string) int {
		var keys struct {
			Revision string `json:"config_revision"`
		}
		decode(call(http.MethodGet, "/v8/management/api-keys", managementKey, ""), &keys)
		request := httptest.NewRequest(http.MethodPatch, "/v8/management/api-keys", strings.NewReader(strings.Replace(body, "REV", keys.Revision, 1)))
		request.Header.Set("Authorization", "Bearer "+managementKey)
		request.Header.Set("X-CPA-API-Key-Contract", "1")
		recorder := httptest.NewRecorder()
		server.engine.ServeHTTP(recorder, request)
		return recorder.Code
	}
	if got := edit(`{"index":1,"new":"my-own-value","config_revision":"REV"}`); got != http.StatusConflict {
		t.Fatalf("replacing the managed value = %d", got)
	}
	if got := edit(`{"index":1,"label":"bench","limits":{"max-requests":5},"config_revision":"REV"}`); got != http.StatusOK {
		t.Fatalf("editing label and limits = %d", got)
	}
}
