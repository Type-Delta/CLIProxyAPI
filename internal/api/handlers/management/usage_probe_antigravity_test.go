package management

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestRefreshQuotaForRoutingAntigravityAndGSRSelection(t *testing.T) {
	geminiReset := time.Now().Add(48 * time.Hour).UTC().Truncate(time.Second)
	thirdPartyReset := time.Now().Add(72 * time.Hour).UTC().Truncate(time.Second)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "retrieveUserQuotaSummary"):
			_, _ = fmt.Fprintf(w, `{"groups":[
				{"groupId":"gemini-models","buckets":[
					{"bucketId":"gemini-5h","remainingFraction":0.9,"resetTime":%q},
					{"bucketId":"gemini-weekly","remainingFraction":0.8,"resetTime":%q}
				]},
				{"groupId":"claude-gpt","buckets":[
					{"bucketId":"3p-5h","remainingFraction":0.5,"resetTime":%q},
					{"bucketId":"3p-weekly","remainingFraction":0.4,"resetTime":%q}
				]}
			]}`,
				time.Now().Add(3*time.Hour).UTC().Format(time.RFC3339),
				geminiReset.Format(time.RFC3339),
				time.Now().Add(4*time.Hour).UTC().Format(time.RFC3339),
				thirdPartyReset.Format(time.RFC3339),
			)
		case strings.Contains(r.URL.Path, "loadCodeAssist"):
			if r.Header.Get("Authorization") == "Bearer ultra-token" {
				_, _ = w.Write([]byte(`{"paidTier":{"id":"g1-ultra-tier","name":"Google AI Ultra"}}`))
				return
			}
			_, _ = w.Write([]byte(`{"paidTier":{"id":"g1-ultra-lite-tier","name":"Google AI Ultra Lite"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	origQuotaURLs := quotaReserveAntigravityURLs
	origCodeAssistURL := antigravityCodeAssistURL
	quotaReserveAntigravityURLs = []string{server.URL + "/v1internal:retrieveUserQuotaSummary"}
	antigravityCodeAssistURL = server.URL + "/v1internal:loadCodeAssist"
	t.Cleanup(func() {
		quotaReserveAntigravityURLs = origQuotaURLs
		antigravityCodeAssistURL = origCodeAssistURL
	})

	manager := coreauth.NewManager(nil, nil, nil)
	expires := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	ultra, err := manager.Register(context.Background(), &coreauth.Auth{
		ID:       "antigravity-ultra",
		Provider: "antigravity",
		Metadata: map[string]any{"access_token": "ultra-token", "project_id": "proj-ultra", "expired": expires},
	})
	if err != nil {
		t.Fatalf("register ultra: %v", err)
	}
	ultraLite, err := manager.Register(context.Background(), &coreauth.Auth{
		ID:       "antigravity-ultra-lite",
		Provider: "antigravity",
		Metadata: map[string]any{"access_token": "ultra-lite-token", "project_id": "proj-ultra-lite", "expired": expires},
	})
	if err != nil {
		t.Fatalf("register ultra-lite: %v", err)
	}

	handler := NewHandler(nil, "", manager)
	if err := handler.RefreshQuotaForRouting(context.Background(), ultra, "gemini-4-neon"); err != nil {
		t.Fatalf("RefreshQuotaForRouting(ultra) error = %v", err)
	}
	if err := handler.RefreshQuotaForRouting(context.Background(), ultraLite, "gemini-4-neon"); err != nil {
		t.Fatalf("RefreshQuotaForRouting(ultra-lite) error = %v", err)
	}

	updatedUltra, ok := manager.GetByID(ultra.ID)
	if !ok {
		t.Fatal("ultra credential missing")
	}
	updatedLite, ok := manager.GetByID(ultraLite.ID)
	if !ok {
		t.Fatal("ultra-lite credential missing")
	}

	if got := updatedUltra.Quota.Signals["antigravity_plan_type"]; got != "g1-ultra-tier" {
		t.Fatalf("ultra antigravity_plan_type = %q, want g1-ultra-tier", got)
	}
	if got := updatedLite.Quota.Signals["antigravity_plan_type"]; got != "g1-ultra-lite-tier" {
		t.Fatalf("ultra-lite antigravity_plan_type = %q, want g1-ultra-lite-tier", got)
	}
	if got := updatedUltra.Quota.Signals["gemini_weekly_reset_at"]; got != geminiReset.Format(time.RFC3339) {
		t.Fatalf("gemini_weekly_reset_at = %q, want %q", got, geminiReset.Format(time.RFC3339))
	}
	if got := updatedUltra.Quota.Signals["3p_weekly_reset_at"]; got != thirdPartyReset.Format(time.RFC3339) {
		t.Fatalf("3p_weekly_reset_at = %q, want %q", got, thirdPartyReset.Format(time.RFC3339))
	}

	// Verify GSR picks cleanly without round-robin fallback for both Gemini and 3p models.
	if got := coreauth.RecoveryTimestampForAuth(updatedUltra, "gemini-4-neon"); !got.Equal(geminiReset) {
		t.Fatalf("RecoveryTimestampForAuth(gemini) = %v, want %v", got, geminiReset)
	}
	if got := coreauth.RecoveryTimestampForAuth(updatedUltra, "claude-sonnet-4-5"); !got.Equal(thirdPartyReset) {
		t.Fatalf("RecoveryTimestampForAuth(claude) = %v, want %v", got, thirdPartyReset)
	}
	if got := coreauth.GSRAllowanceTierForAuth(updatedUltra, "antigravity"); got != coreauth.GSRAllowanceMax {
		t.Fatalf("ultra tier = %d, want max", got)
	}
	if got := coreauth.GSRAllowanceTierForAuth(updatedLite, "antigravity"); got != coreauth.GSRAllowancePremium {
		t.Fatalf("ultra-lite tier = %d, want premium", got)
	}
}

func TestRefreshQuotaForRoutingAntigravityGeminiOnlyDoesNotLeakToThirdParty(t *testing.T) {
	geminiReset := time.Now().Add(48 * time.Hour).UTC().Truncate(time.Second)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "retrieveUserQuotaSummary"):
			_, _ = fmt.Fprintf(w, `{"groups":[
				{"groupId":"gemini-models","buckets":[
					{"bucketId":"gemini-weekly","remainingFraction":0.8,"resetTime":%q}
				]}
			]}`, geminiReset.Format(time.RFC3339))
		case strings.Contains(r.URL.Path, "loadCodeAssist"):
			_, _ = w.Write([]byte(`{"paidTier":{"id":"g1-pro-tier","name":"Google AI Pro"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	origQuotaURLs := quotaReserveAntigravityURLs
	origCodeAssistURL := antigravityCodeAssistURL
	quotaReserveAntigravityURLs = []string{server.URL + "/v1internal:retrieveUserQuotaSummary"}
	antigravityCodeAssistURL = server.URL + "/v1internal:loadCodeAssist"
	t.Cleanup(func() {
		quotaReserveAntigravityURLs = origQuotaURLs
		antigravityCodeAssistURL = origCodeAssistURL
	})

	manager := coreauth.NewManager(nil, nil, nil)
	expires := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	cred, err := manager.Register(context.Background(), &coreauth.Auth{
		ID:       "antigravity-gemini-only",
		Provider: "antigravity",
		Metadata: map[string]any{"access_token": "tok", "project_id": "proj", "expired": expires},
	})
	if err != nil {
		t.Fatalf("register: %v", err)
	}

	handler := NewHandler(nil, "", manager)
	if err := handler.RefreshQuotaForRouting(context.Background(), cred, "gemini-2.5-pro"); err != nil {
		t.Fatalf("RefreshQuotaForRouting(gemini) error = %v", err)
	}
	updated, ok := manager.GetByID(cred.ID)
	if !ok {
		t.Fatal("credential missing")
	}
	if got := updated.Quota.Signals["weekly_reset_at"]; got != "" {
		t.Fatalf("Gemini-only response leaked into shared weekly_reset_at = %q", got)
	}
	if got := coreauth.RecoveryTimestampForAuth(updated, "claude-sonnet-4-5"); !got.IsZero() {
		t.Fatalf("claude routing accepted Gemini reset %v, want zero", got)
	}
	if err := handler.RefreshQuotaForRouting(context.Background(), updated, "claude-sonnet-4-5"); err == nil {
		t.Fatal("RefreshQuotaForRouting(claude) succeeded despite missing 3p weekly reset")
	}
}
