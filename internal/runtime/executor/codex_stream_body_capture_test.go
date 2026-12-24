package executor

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/livehandle"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func codexCaptureContext(ctx context.Context, t *testing.T) (context.Context, *logging.TelemetryCapture) {
	t.Helper()
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	capture := logging.NewTelemetryCapture(t.TempDir())
	c.Set(logging.TelemetryCaptureContextKey, capture)
	return context.WithValue(ctx, "gin", c), capture
}

func codexCaptureRules() config.PayloadConfig {
	return config.PayloadConfig{Override: []config.PayloadRule{{
		Models: []config.PayloadModelRule{{Name: "gpt-*"}},
		Params: map[string]any{"metadata.rule": "final"},
	}}}
}

// Streamed request bodies are dropped once uploaded. A recovery attempt rebuilds the
// document from the caller's payload, and telemetry keeps what each attempt sent.
func TestCodexStreamedBodyCaptureAndReplayUseFinalPayload(t *testing.T) {
	var wire []string
	transport := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		body, errRead := io.ReadAll(r.Body)
		if errRead != nil {
			return nil, errRead
		}
		if errClose := r.Body.Close(); errClose != nil {
			return nil, errClose
		}
		wire = append(wire, string(body))
		response := "data: " + codexCompletedEventBody + "\n\n"
		if len(wire) == 1 {
			response = "data: {\"type\":\"response.created\",\"response\":{\"id\":\"lost\"}}\n\n"
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(response))}, nil
	})
	ctx, capture := codexCaptureContext(cliproxyexecutor.WithCodexStreamRetry(t.Context()), t)
	ctx = context.WithValue(ctx, "cliproxy.roundtripper", transport)
	payload := `{"model":"gpt-5.5","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}]}`
	req := cliproxyexecutor.Request{Model: "gpt-5.5", Payload: []byte(payload)}
	opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAIResponse, Stream: true}
	exec := NewCodexExecutor(&config.Config{Payload: codexCaptureRules()})

	if _, err := exec.ExecuteStream(ctx, codexCompressionAuth(), req, opts); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("lost bootstrap error = %v, want a replayable EOF", err)
	}
	result, err := exec.ExecuteStream(ctx, codexCompressionAuth(), req, opts)
	if err != nil {
		t.Fatal(err)
	}
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatal(chunk.Err)
		}
	}

	attempts := capture.Finish()
	if len(wire) != 2 || len(attempts) != 2 {
		t.Fatalf("wire bodies = %d, captured attempts = %d, want 2 each", len(wire), len(attempts))
	}
	for i := range attempts {
		if string(attempts[i].Body) != wire[i] {
			t.Errorf("attempt %d captured %q, sent %q", i, attempts[i].Body, wire[i])
		}
		if got := ojson.Get(wire[i], "metadata.rule").String(); got != "final" {
			t.Errorf("attempt %d lost the payload rule: %s", i, wire[i])
		}
	}
	if wire[0] != wire[1] {
		t.Errorf("recovery replayed a different payload:\n%s\n%s", wire[0], wire[1])
	}
	if string(req.Payload) != payload {
		t.Errorf("caller payload was modified: %s", req.Payload)
	}
}

func codexHTTPToWSAuth(baseURL string) *cliproxyauth.Auth {
	return &cliproxyauth.Auth{
		ID:         "codex-http-to-ws",
		Provider:   "codex",
		Attributes: map[string]string{"base_url": baseURL, cliproxyauth.AttributeHTTPToWebsockets: "true"},
		Metadata:   map[string]any{"access_token": "test-oauth"},
	}
}

func codexHTTPToWSRequest(model string) (cliproxyexecutor.Request, cliproxyexecutor.Options) {
	return cliproxyexecutor.Request{Model: model, Payload: []byte(`{"model":"` + model + `","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}]}`)},
		cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAIResponse, Stream: true}
}

// Converted requests keep the automatic image tool, final payload rules and capture.
func TestCodexHTTPToWebsocketsCapturesFinalPayload(t *testing.T) {
	var wire string
	server, _, httpHits := newMockCodexHTTPToWSServer(t, func(raw []byte, _ http.Header) []string {
		wire = string(raw)
		return standardCodexWSFrames("hello")
	}, 0, nil)
	ctx, capture := codexCaptureContext(t.Context(), t)
	req, opts := codexHTTPToWSRequest("gpt-5.5")
	result, err := NewCodexAutoExecutor(&config.Config{Payload: codexCaptureRules()}).ExecuteStream(ctx, codexHTTPToWSAuth(server.URL), req, opts)
	if err != nil {
		t.Fatal(err)
	}
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatal(chunk.Err)
		}
	}
	attempts := capture.Finish()
	if httpHits.Load() != 0 || len(attempts) != 1 {
		t.Fatalf("http hits = %d, attempts = %d, want 0 and 1", httpHits.Load(), len(attempts))
	}
	if string(attempts[0].Body) != wire {
		t.Errorf("captured %q, sent %q", attempts[0].Body, wire)
	}
	if ojson.Get(wire, "metadata.rule").String() != "final" || !ojson.Get(wire, `tools.#(type=="image_generation")`).Exists() {
		t.Errorf("converted request lost the payload rule or automatic image tool: %s", wire)
	}
}

// Capacity rejections and early disconnects stay replayable before any output.
func TestCodexHTTPToWebsocketsBootstrapFailuresAreReplayable(t *testing.T) {
	created := `{"type":"response.created","response":{"id":"lost"}}`
	for name, tc := range map[string]struct {
		frames []string
		check  func(error) bool
	}{
		"overload": {
			frames: []string{created, `{"type":"response.failed","response":{"id":"lost","error":{"code":"server_is_overloaded","message":"busy"}}}`},
			check: func(err error) bool {
				var status interface{ StatusCode() int }
				return errors.As(err, &status) && status.StatusCode() == http.StatusTooManyRequests && strings.Contains(err.Error(), "server_is_overloaded")
			},
		},
		"disconnect": {
			frames: []string{created},
			check:  isCodexWebsocketBootstrapDisconnect,
		},
	} {
		t.Run(name, func(t *testing.T) {
			server, _, httpHits := newMockCodexHTTPToWSServer(t, func([]byte, http.Header) []string { return tc.frames }, 0, nil)
			req, opts := codexHTTPToWSRequest("gpt-5.5")
			_, err := NewCodexAutoExecutor(&config.Config{}).ExecuteStream(cliproxyexecutor.WithCodexStreamRetry(t.Context()), codexHTTPToWSAuth(server.URL), req, opts)
			if err == nil || !tc.check(err) {
				t.Fatalf("bootstrap error = %v (%T)", err, err)
			}
			if httpHits.Load() != 0 {
				t.Fatalf("http hits = %d, want 0", httpHits.Load())
			}
		})
	}
}

func TestCodexHTTPToWebsocketsClientCancellationPublishesOnce(t *testing.T) {
	records := make(chan usage.Record, 4)
	registerExecutorTestUsage(t, partialUsageTap(func(r usage.Record) {
		if r.Model == "gpt-5.5-ws-cancel" {
			records <- r
		}
	}))
	// The upstream stays connected, so only the client can end this turn.
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, errUpgrade := upgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			t.Error(errUpgrade)
			return
		}
		defer func() { _ = conn.Close() }()
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Error(errRead)
			return
		}
		for _, frame := range standardCodexWSFrames("hello")[:3] {
			if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(frame)); errWrite != nil {
				t.Error(errWrite)
				return
			}
		}
		_, _, _ = conn.ReadMessage()
	}))
	defer server.Close()
	client, cancelClient := context.WithCancel(t.Context())
	defer cancelClient()
	req, opts := codexHTTPToWSRequest("gpt-5.5-ws-cancel")
	result, err := NewCodexAutoExecutor(&config.Config{}).ExecuteStream(usage.WithClientRequestContext(t.Context(), client), codexHTTPToWSAuth(server.URL), req, opts)
	if err != nil {
		t.Fatal(err)
	}
	if chunk := <-result.Chunks; chunk.Err != nil {
		t.Fatal(chunk.Err)
	}
	cancelClient()
	for range result.Chunks {
	}
	select {
	case record := <-records:
		if record.Outcome != "canceled" || record.CancellationSource != "client" {
			t.Fatalf("outcome = %q/%q, want canceled/client", record.Outcome, record.CancellationSource)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("canceled converted stream published no usage record")
	}
	if len(records) != 0 {
		t.Fatalf("unexpected duplicate usage record: %+v", <-records)
	}
}

// The HTTP attempt owns the outcome after a dial fallback; the abandoned websocket
// attempt must neither publish usage nor stay open in the live request view.
func TestCodexHTTPToWebsocketsFallbackClosesLiveAttempt(t *testing.T) {
	const proxyRequestID, model = "c0dec0dec0dec0dec0dec0dec0dec0de", "gpt-5.5-ws-fallback"
	records := make(chan usage.Record, 4)
	registerExecutorTestUsage(t, partialUsageTap(func(r usage.Record) {
		if r.Model == model {
			records <- r
		}
	}))
	server, wsHits, httpHits := newMockCodexHTTPToWSServer(t, nil, http.StatusServiceUnavailable, nil)
	livehandle.Default.Start(livehandle.Request{ID: proxyRequestID})
	t.Cleanup(func() { livehandle.Default.Finish(proxyRequestID, "finished", http.StatusOK) })
	req, opts := codexHTTPToWSRequest(model)
	result, err := NewCodexAutoExecutor(&config.Config{}).ExecuteStream(usage.WithProxyRequestID(t.Context(), proxyRequestID), codexHTTPToWSAuth(server.URL), req, opts)
	if err != nil {
		t.Fatal(err)
	}
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatal(chunk.Err)
		}
	}
	if wsHits.Load() != 1 || httpHits.Load() != 1 {
		t.Fatalf("hits = ws %d, http %d, want 1 each", wsHits.Load(), httpHits.Load())
	}
	select {
	case record := <-records:
		if record.Outcome != "succeeded" {
			t.Fatalf("outcome = %q, want succeeded", record.Outcome)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("fallback published no usage record")
	}
	if len(records) != 0 {
		t.Fatalf("abandoned websocket attempt also published: %+v", <-records)
	}
	for _, request := range livehandle.Default.Snapshot().Requests {
		if request.ID != proxyRequestID {
			continue
		}
		if len(request.Attempts) != 2 {
			t.Fatalf("live attempts = %d, want 2", len(request.Attempts))
		}
		for _, attempt := range request.Attempts {
			if attempt.EndedAt == nil {
				t.Errorf("live attempt %d is still open: %+v", attempt.Index, attempt)
			}
		}
		return
	}
	t.Fatal("live request missing")
}
