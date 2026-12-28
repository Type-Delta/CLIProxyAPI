package api

import (
	"bufio"
	"bytes"
	"compress/gzip"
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
		Key         string                   `json:"key"`
		Assignments []struct{ Lease string } `json:"assignments"`
	}
	decode(call(http.MethodPost, "/v8/benchmark-runner/poll", paired.Token, poll), &work)
	models := func(token string) int { return call(http.MethodGet, "/v1/models", token, "").Code }
	if models(work.Key) != http.StatusOK || models(proxyconfig.BenchmarkAPIKey) != http.StatusUnauthorized || models(paired.Token) != http.StatusUnauthorized {
		t.Fatal("only the temporary value may authenticate as the benchmark key")
	}
	if got := call(http.MethodPost, base+"/cancel", managementKey, `{}`); got.Code != http.StatusOK || models(work.Key) != http.StatusUnauthorized {
		t.Fatalf("cancel = %d and the key still works = %v", got.Code, models(work.Key) == http.StatusOK)
	}
	if len(work.Assignments) != 1 {
		t.Fatalf("assignments = %+v", work.Assignments)
	}
	for _, tc := range []struct {
		token, lease string
		want         int
	}{
		{managementKey, work.Assignments[0].Lease, http.StatusUnauthorized},
		{paired.Token, "missing:0:1", http.StatusGone},
		{paired.Token, work.Assignments[0].Lease, http.StatusNotFound},
	} {
		var body bytes.Buffer
		compressor := gzip.NewWriter(&body)
		_, _ = compressor.Write([]byte(`{"try_id":"` + tc.lease + `"}`))
		if err := compressor.Close(); err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, "/v8/benchmark-runner/logs", &body)
		req.Header.Set("Authorization", "Bearer "+tc.token)
		req.Header.Set("Content-Encoding", "gzip")
		recorder := httptest.NewRecorder()
		server.engine.ServeHTTP(recorder, req)
		if recorder.Code != tc.want {
			t.Fatalf("runner logs status = %d, want %d: %s", recorder.Code, tc.want, recorder.Body)
		}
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

func TestBenchmarkStream(t *testing.T) {
	const managementKey = "benchmark-stream-key"
	t.Setenv("MANAGEMENT_PASSWORD", managementKey)
	server := newTestServerWithConfig(t, &proxyconfig.Config{SDKConfig: sdkconfig.SDKConfig{
		APIKeys: []proxyconfig.APIKeyEntry{{Key: "test-key"}}}})
	if err := os.WriteFile(server.configFilePath, []byte("access:\n  api-keys:\n    - \"test-key\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	live := httptest.NewServer(server.engine)
	// The test's context ends first, which closes the stream.
	t.Cleanup(live.Close)
	call := func(method, path, token, body string) *http.Response {
		t.Helper()
		request, err := http.NewRequestWithContext(t.Context(), method, live.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+token)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = response.Body.Close() })
		return response
	}
	const base = "/v8/management/analytics/benchmarks"
	for _, token := range []string{"", "test-key"} {
		if got := call(http.MethodGet, base+"/stream", token, ""); got.StatusCode != http.StatusUnauthorized {
			t.Fatalf("the stream accepted %q: %d", token, got.StatusCode)
		}
	}
	if got := call(http.MethodGet, base+"/logs/telemetry?id=missing:1:1", managementKey, ""); got.StatusCode != http.StatusNotFound {
		t.Fatalf("missing telemetry = %d", got.StatusCode)
	}
	stream := call(http.MethodGet, base+"/stream", managementKey, "")
	if stream.StatusCode != http.StatusOK || !strings.HasPrefix(stream.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("stream = %d %v", stream.StatusCode, stream.Header)
	}
	lines := bufio.NewScanner(stream.Body)
	lines.Buffer(nil, 1<<20)
	next := func() map[string]any {
		t.Helper()
		for lines.Scan() {
			if data, found := strings.CutPrefix(lines.Text(), "data: "); found {
				var message map[string]any
				if err := json.Unmarshal([]byte(data), &message); err != nil {
					t.Fatal(err)
				}
				return message
			}
		}
		t.Fatalf("the stream ended: %v", lines.Err())
		return nil
	}
	status, samples, events := next(), next(), next()
	settings, _ := status["status"].(map[string]any)["settings"].(map[string]any)
	if status["type"] != "status" || settings["task_headroom_mb"] != float64(2048) {
		t.Fatalf("status = %v", status)
	}
	if samples["type"] != "samples" || samples["reset"] != true || events["type"] != "events" || events["reset"] != true {
		t.Fatalf("samples = %v, events = %v", samples, events)
	}
	var paired struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(call(http.MethodPost, base+"/runner-token", managementKey, `{}`).Body).Decode(&paired); err != nil {
		t.Fatal(err)
	}
	poll := `{"host":"box","version":"1.1.0","suite_revision":"rev","cases":["a"],"running":[],"free_slots":1,"measures_resources":true,` +
		`"resources":{"host":{"cpu_percent":12.5,"cpus":12,"memory_total_mb":32768,"memory_available_mb":20000},"tasks":[]}}`
	if got := call(http.MethodPost, "/v8/benchmark-runner/poll", paired.Token, poll); got.StatusCode != http.StatusOK {
		t.Fatalf("poll = %d", got.StatusCode)
	}
	seen := map[string]bool{}
	for !seen["samples"] || !seen["runner_online"] || !seen["online status"] {
		message := next()
		switch message["type"] {
		case "samples":
			sample := message["samples"].([]any)[0].(map[string]any)
			if message["reset"] != false || sample["host"].(map[string]any)["cpu_percent"] != 12.5 || sample["at"] == "0001-01-01T00:00:00Z" {
				t.Fatalf("sample = %v", message)
			}
			seen["samples"] = true
		case "events":
			seen[message["events"].([]any)[0].(map[string]any)["kind"].(string)] = true
		case "status":
			runner := message["status"].(map[string]any)["runner"].(map[string]any)
			seen["online status"] = seen["online status"] || runner["online"] == true
		}
	}
	// Clients that do not know the headroom setting must not reset it.
	put := func(extra string) float64 {
		t.Helper()
		body := `{"models":[],"interval_days":7,"start_time":"02:00","time_zone":"UTC","task_count":1,"repeats":1,"concurrency":1,"drop_percent":30` + extra + `}`
		var saved struct {
			Settings struct {
				Headroom float64 `json:"task_headroom_mb"`
			} `json:"settings"`
		}
		if err := json.NewDecoder(call(http.MethodPut, base+"/settings", managementKey, body).Body).Decode(&saved); err != nil {
			t.Fatal(err)
		}
		return saved.Settings.Headroom
	}
	if set, kept := put(`,"task_headroom_mb":512`), put(""); set != 512 || kept != 512 {
		t.Fatalf("headroom = %v, then %v", set, kept)
	}
}
