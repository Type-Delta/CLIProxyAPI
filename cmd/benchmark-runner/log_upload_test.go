package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/agentdocs"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/api/handlers/management"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/clickhouse/chtest"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
)

const logTestLease = "20261015T120000Z:0:1"

func putLogFile(t *testing.T, dir, path, content string) {
	t.Helper()
	full := filepath.Join(dir, path)
	if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestBuildLogUpload(t *testing.T) {
	work := t.TempDir()
	dir := filepath.Join(work, "runs", taskID(logTestLease))
	key := "key-to-redact"
	encodedWork, err := json.Marshal(work)
	if err != nil {
		t.Fatal(err)
	}
	putLogFile(t, dir, "grading.log", "begin "+work+"\n"+strings.Repeat("x", 1<<20)+"\nsummary "+key)
	putLogFile(t, dir, "output/instances/x/run/agent_server_pty.log", strings.Repeat("t", 1<<19)+"\nexit")
	putLogFile(t, dir, "output/results.json", "report")
	putLogFile(t, dir, "suite/result.json", "hidden grader")
	putLogFile(t, dir, "secrets/secret", "hidden credential")
	putLogFile(t, dir, "output/instances/x/trajectory.json", `{"steps":[
		{"source":"agent","timestamp":"2026-10-15T12:01:00Z","message":"`+key+`","reasoning":{"a":true},
		 "tool_calls":[{"tool_call_id":1,"function_name":"shell","arguments":{"command":"curl","path":`+string(encodedWork)+`}},{"tool_call_id":"two","function_name":"read"}],
		 "observation":{"results":[{"source_call_id":"two","content":"output two"}]}},
		{"source":2,"message":false,"observation":{"results":[{"source_call_id":1,"content":"output one"},{"source_call_id":1,"content":23}]}},
		{"tool_calls":"unknown","timestamp":2}, null
	]}`)
	outside := filepath.Join(work, "outside")
	putLogFile(t, work, "outside", "outside the try")
	if err := os.Symlink(outside, filepath.Join(dir, "model.patch")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(work, "runs"), filepath.Join(dir, "output/instances/x/bootstrap")); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	upload := buildLogUpload(root, logTestLease, work, key)
	if len(upload.Steps) != 5 || len(upload.Files) != 3 {
		t.Fatalf("steps = %+v, number of files = %d", upload.Steps, len(upload.Files))
	}
	first, second, third := upload.Steps[0], upload.Steps[1], upload.Steps[2]
	if first.Step != 1 || first.Call != 1 || first.At == nil || first.Message != "<redacted>" ||
		first.Reasoning != `{"a":true}` || first.Output != "output one\n23" || !strings.Contains(first.Arguments, "<redacted>") ||
		second.Call != 2 || second.Message != "" || second.Reasoning != "" || second.Output != "output two" ||
		third.Step != 2 || third.Call != 0 || third.Source != "2" || third.Message != "false" {
		t.Fatalf("incorrect step normalization: %+v", upload.Steps)
	}
	grade, terminal := upload.Files[0], upload.Files[2]
	if grade.Name != "grading.log" || !grade.Truncated || grade.Bytes <= 1<<20 || len(grade.Content) > 1<<20 ||
		!strings.HasPrefix(grade.Content, "begin <redacted>\n") || !strings.HasSuffix(grade.Content, "summary <redacted>") ||
		!strings.Contains(grade.Content, truncationLine) {
		t.Fatalf("incorrect grading truncation: bytes=%d truncated=%v content length=%d", grade.Bytes, grade.Truncated, len(grade.Content))
	}
	if terminal.Name != benchmark.TerminalLog || !terminal.Truncated || terminal.Bytes <= 256<<10 ||
		len(terminal.Content) > 256<<10 || !strings.HasSuffix(terminal.Content, "\nexit") {
		t.Fatalf("incorrect terminal truncation: bytes=%d truncated=%v content length=%d", terminal.Bytes, terminal.Truncated, len(terminal.Content))
	}
}

func TestLogUploadMarkersAndRetries(t *testing.T) {
	for _, status := range []int{http.StatusNoContent, http.StatusServiceUnavailable, http.StatusGone, http.StatusNotFound, http.StatusBadRequest} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			work := t.TempDir()
			id := taskID(logTestLease)
			dir := filepath.Join(work, "runs", id)
			putLogFile(t, dir, "margin.log", "sample")
			then := time.Date(2026, 10, 15, 12, 0, 0, 0, time.UTC)
			if err := os.Chtimes(dir, then, then); err != nil {
				t.Fatal(err)
			}
			calls := make(chan struct{}, 3)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Content-Encoding") != "gzip" || r.URL.Path != "/v8/benchmark-runner/logs" {
					t.Error("incorrect upload request")
				}
				calls <- struct{}{}
				w.WriteHeader(status)
			}))
			defer server.Close()
			u := &logUploader{client: newClient(server.URL, "runner"), workDir: work,
				active: map[string]bool{id: true}, wake: make(chan struct{}, 1), keys: make(map[string]string)}
			if err := u.scan(t.Context()); err != nil || len(calls) != 0 {
				t.Fatalf("active folder upload: calls=%d err=%v", len(calls), err)
			}
			u.finish(id, "current-key")
			for i := range 2 {
				err := u.scan(t.Context())
				_, errMarker := os.Stat(filepath.Join(dir, logMarker))
				marked := status != http.StatusServiceUnavailable && status != http.StatusNotFound
				if marked != (errMarker == nil) || marked != (err == nil) {
					t.Fatalf("scan %d, marker=%v upload=%v", i+1, errMarker, err)
				}
				if status == http.StatusNotFound && err != errLogRouteMissing {
					t.Fatalf("404 should use the slow retry: %v", err)
				}
				wantCalls := i + 1
				if marked {
					wantCalls = 1
				}
				if len(calls) != wantCalls {
					t.Fatalf("calls = %d, want %d", len(calls), wantCalls)
				}
			}
			if info, err := os.Stat(dir); err != nil || !info.ModTime().Equal(then) {
				t.Fatalf("upload changed pruning order: %v %v", info, err)
			}
		})
	}
}

func TestRunnerUploadThroughClickHouseAndDocumentedSQL(t *testing.T) {
	handle := chtest.Handle(t)
	work := t.TempDir()
	path := filepath.Join(work, "benchmarks.json")
	putLogFile(t, work, "benchmarks.json", `{
	  "schema_version":1,
	  "sets":[{"id":"20261015T120000Z","state":"completed",
	    "attempts":[{"id":0,"tries":1,"state":"done","outcome":"fail"}]}]
	}`)
	seed, err := benchmark.New(benchmark.Options{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	token, err := seed.CreateRunnerToken()
	if err != nil {
		t.Fatal(err)
	}
	h := management.NewHandler(&config.Config{ClickHouse: config.DefaultClickHouseConfig()}, "", nil)
	h.SetClickHouse(handle)
	if err = h.EnableBenchmarks(path); err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	router.POST("/v8/benchmark-runner/logs", h.BenchmarkRunnerMiddleware(), h.UploadBenchmarkRunnerLogs)
	router.POST("/v8/management/telemetry/query", h.PostTelemetryQuery)
	server := httptest.NewServer(router)
	defer server.Close()
	dir := filepath.Join(work, "runs", taskID(logTestLease))
	putLogFile(t, dir, "grading.log", "test fixture failed")
	putLogFile(t, dir, "output/instances/x/trajectory.json", `{"steps":[{"message":"working","tool_calls":[{"tool_call_id":"c","function_name":"shell","arguments":{"command":"curl example.invalid"}}],"observation":{"results":[{"source_call_id":"c","content":"network unavailable"}]}},{"message":"second step"}]}`)
	u := &logUploader{client: newClient(server.URL, token), workDir: work}
	if err := u.scan(t.Context()); err != nil {
		t.Fatal(err)
	}
	document, err := agentdocs.Files.ReadFile("sql.md")
	if err != nil {
		t.Fatal(err)
	}
	runSQL := func(table string) string {
		t.Helper()
		for _, block := range strings.Split(string(document), "```sql\n")[1:] {
			sql, _, _ := strings.Cut(block, "\n```")
			if !strings.Contains(sql, "FROM "+table+" FINAL") {
				continue
			}
			comment, _, _ := strings.Cut(sql, "\n")
			params, ok := strings.CutPrefix(comment, "-- test-params: ")
			if !ok {
				t.Fatal("missing documented test parameters")
			}
			body, errMarshal := json.Marshal(map[string]any{"sql": sql, "params": json.RawMessage(params)})
			if errMarshal != nil {
				t.Fatal(errMarshal)
			}
			query := httptest.NewRecorder()
			router.ServeHTTP(query, httptest.NewRequest(http.MethodPost, "/v8/management/telemetry/query", bytes.NewReader(body)))
			if query.Code != http.StatusOK {
				t.Fatalf("query: %d %s", query.Code, query.Body)
			}
			return query.Body.String()
		}
		t.Fatalf("no documented query for %s", table)
		return ""
	}
	if steps := runSQL("benchmark_steps"); !strings.Contains(steps, "network unavailable") || !strings.Contains(steps, "second step") {
		t.Fatalf("steps = %s", steps)
	}
	if files := runSQL("benchmark_files"); !strings.Contains(files, "test fixture failed") {
		t.Fatalf("files = %s", files)
	}
	shorter := benchmark.LogUpload{TryID: logTestLease, Steps: []benchmark.LogStep{{Step: 1, Message: "shorter replacement"}}}
	for range 2 {
		if err := u.client.uploadLogs(t.Context(), shorter); err != nil {
			t.Fatal(err)
		}
	}
	steps := runSQL("benchmark_steps")
	if strings.Count(steps, "shorter replacement") != 1 || strings.Contains(steps, "second step") || strings.Contains(steps, "network unavailable") {
		t.Fatalf("replacement steps = %s", steps)
	}
	if files := runSQL("benchmark_files"); strings.Contains(files, "test fixture failed") {
		t.Fatalf("replacement files = %s", files)
	}
}
