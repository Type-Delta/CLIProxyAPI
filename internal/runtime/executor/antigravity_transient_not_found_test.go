package executor

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

// Body observed from daily-cloudcode-pa mid-session; the identical retry succeeds.
const antigravityTransientNotFoundBody = `{"error":{"code":404,"message":"Requested entity was not found.","status":"NOT_FOUND"}}`

func TestIsAntigravityTransientNotFound(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		want   bool
	}{
		{"generic not found", http.StatusNotFound, antigravityTransientNotFoundBody, true},
		{"wrapped array", http.StatusNotFound, "[" + antigravityTransientNotFoundBody + "]", true},
		{"specific model not found", http.StatusNotFound, `{"error":{"code":404,"message":"Model gemini-x is not found.","status":"NOT_FOUND"}}`, false},
		{"other status", http.StatusBadRequest, antigravityTransientNotFoundBody, false},
		{"plain text", http.StatusNotFound, "Requested entity was not found.", false},
	}
	for _, tc := range cases {
		if got := helps.IsAntigravityTransientNotFound(tc.status, []byte(tc.body)); got != tc.want {
			t.Errorf("%s: IsAntigravityTransientNotFound = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestAntigravityTransientNotFoundRetriesSameAuth(t *testing.T) {
	reqPayload := []byte(`{"request":{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}}`)
	okBody := `{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"recovered"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1,"candidatesTokenCount":1,"totalTokenCount":2}}}`
	opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatAntigravity, ResponseFormat: sdktranslator.FormatAntigravity}

	t.Run("stream recovers after one 404", func(t *testing.T) {
		installFakeTPUSleeper(t, nil)
		var attempts atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.ReadAll(r.Body)
			if attempts.Add(1) == 1 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(antigravityTransientNotFoundBody))
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: " + okBody + "\n\n"))
		}))
		defer server.Close()
		exec := NewAntigravityExecutor(&config.Config{})
		auth := newIssue7882Auth("transient-404-stream", server.URL)
		t.Cleanup(func() { closeAntigravityAuthIdleTransports(auth) })

		stream, err := exec.ExecuteStream(context.Background(), auth, cliproxyexecutor.Request{Model: "gemini-4-argon", Payload: reqPayload}, opts)
		if err != nil {
			t.Fatalf("ExecuteStream() error = %v, want same-auth recovery", err)
		}
		var out strings.Builder
		for chunk := range stream.Chunks {
			if chunk.Err != nil {
				t.Fatalf("stream chunk error = %v", chunk.Err)
			}
			out.Write(chunk.Payload)
		}
		if !strings.Contains(out.String(), "recovered") || attempts.Load() != 2 {
			t.Fatalf("attempts=%d payload=%q, want 2 attempts and recovered payload", attempts.Load(), out.String())
		}
	})

	t.Run("exhausted retries report a short cooldown", func(t *testing.T) {
		installFakeTPUSleeper(t, nil)
		var attempts atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.ReadAll(r.Body)
			attempts.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(antigravityTransientNotFoundBody))
		}))
		defer server.Close()
		exec := NewAntigravityExecutor(&config.Config{})
		auth := newIssue7882Auth("transient-404-exhaust", server.URL)
		t.Cleanup(func() { closeAntigravityAuthIdleTransports(auth) })

		_, err := exec.Execute(context.Background(), auth, cliproxyexecutor.Request{Model: "gemini-4-argon", Payload: reqPayload}, opts)
		var sErr statusErr
		if !errors.As(err, &sErr) || sErr.StatusCode() != http.StatusNotFound {
			t.Fatalf("Execute() err = %#v, want 404 statusErr", err)
		}
		if got := attempts.Load(); got != 1+helps.AntigravityMaxTPURetries {
			t.Fatalf("attempts = %d, want %d", got, 1+helps.AntigravityMaxTPURetries)
		}
		if ra := sErr.RetryAfter(); ra == nil || *ra != antigravityTransientNotFoundCooldown {
			t.Fatalf("RetryAfter = %v, want %s", ra, antigravityTransientNotFoundCooldown)
		}
	})

	t.Run("specific not found is neither retried nor shortened", func(t *testing.T) {
		installFakeTPUSleeper(t, nil)
		var attempts atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.ReadAll(r.Body)
			attempts.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"code":404,"message":"Model gemini-x is not found.","status":"NOT_FOUND"}}`))
		}))
		defer server.Close()
		exec := NewAntigravityExecutor(&config.Config{})
		auth := newIssue7882Auth("specific-404", server.URL)
		t.Cleanup(func() { closeAntigravityAuthIdleTransports(auth) })

		_, err := exec.Execute(context.Background(), auth, cliproxyexecutor.Request{Model: "gemini-4-argon", Payload: reqPayload}, opts)
		var sErr statusErr
		if !errors.As(err, &sErr) || sErr.StatusCode() != http.StatusNotFound || attempts.Load() != 1 || sErr.RetryAfter() != nil {
			t.Fatalf("err=%#v attempts=%d, want single 404 without RetryAfter", err, attempts.Load())
		}
	})
}
