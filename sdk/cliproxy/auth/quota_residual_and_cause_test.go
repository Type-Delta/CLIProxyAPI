package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/failureclass"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

func TestApplyProviderQuotaBarsPreservesSameResetResidualCooldown(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	resetAt := now.Add(140 * time.Hour)
	model := "gemini-4-neon"
	authID := "antigravity-residual-guard"

	m := NewManager(nil, nil, nil)
	a := &Auth{
		ID:       authID,
		Provider: "antigravity",
		Status:   StatusActive,
		ModelStates: map[string]*ModelState{
			model: {
				Status:         StatusError,
				Unavailable:    true,
				NextRetryAfter: resetAt,
				StatusMessage:  "Individual quota reached",
				LastError: &Error{
					HTTPStatus: http.StatusTooManyRequests,
					Message:    "Individual quota reached. Please upgrade your subscription to increase your limits.",
				},
				Quota: QuotaState{
					Exceeded:      true,
					Reason:        "quota",
					NextRecoverAt: resetAt,
				},
				UpdatedAt: now,
			},
		},
	}
	if _, err := m.Register(context.Background(), a); err != nil {
		t.Fatalf("Register: %v", err)
	}

	// Tiny residual fraction (<5%) for the same reset window alongside a healthy 5h bar must NOT wipe the cooldown.
	changed, err := m.ApplyProviderQuotaBarsForModels(context.Background(), authID, []QuotaReserveBar{
		{RemainingPercent: 100, ResetAt: now.Add(5 * time.Hour)},
		{RemainingPercent: 0.241, ResetAt: resetAt.Add(30 * time.Second)},
	}, []string{model})
	if err != nil {
		t.Fatalf("ApplyProviderQuotaBarsForModels (residual): %v", err)
	}
	if changed {
		t.Fatalf("expected residual fraction for same reset window to leave cooldown unchanged")
	}
	stored, ok := m.GetByID(authID)
	if !ok || stored == nil {
		t.Fatalf("missing auth %s", authID)
	}
	state := existingModelState(stored, model)
	if state == nil || !state.Quota.Exceeded || !state.Unavailable {
		t.Fatalf("expected active quota cooldown to survive residual poll, got %+v", state)
	}

	// A genuine recovery (e.g. plan upgrade jumping remaining quota to 100%) must clear the cooldown immediately.
	changed, err = m.ApplyProviderQuotaBarsForModels(context.Background(), authID, []QuotaReserveBar{
		{RemainingPercent: 100, ResetAt: now.Add(5 * time.Hour)},
		{RemainingPercent: 100, ResetAt: resetAt},
	}, []string{model})
	if err != nil {
		t.Fatalf("ApplyProviderQuotaBarsForModels (upgrade): %v", err)
	}
	if !changed {
		t.Fatalf("expected 100%% quota report to clear cooldown")
	}
	stored, _ = m.GetByID(authID)
	state = existingModelState(stored, model)
	if state != nil && (state.Quota.Exceeded || state.Unavailable) {
		t.Fatalf("expected cooldown cleared after upgrade, got %+v", state)
	}
}

func TestApplyProviderQuotaBarsRecoversWhenResetWindowAdvances(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	oldReset := now.Add(2 * time.Hour)
	newReset := now.Add(7 * 24 * time.Hour)
	model := "gemini-4-neon"
	authID := "antigravity-reset-advanced"

	m := NewManager(nil, nil, nil)
	a := &Auth{
		ID:       authID,
		Provider: "antigravity",
		Status:   StatusActive,
		ModelStates: map[string]*ModelState{
			model: {
				Status:         StatusError,
				Unavailable:    true,
				NextRetryAfter: oldReset,
				Quota: QuotaState{
					Exceeded:      true,
					Reason:        "quota",
					NextRecoverAt: oldReset,
				},
				UpdatedAt: now,
			},
		},
	}
	if _, err := m.Register(context.Background(), a); err != nil {
		t.Fatalf("Register: %v", err)
	}

	changed, err := m.ApplyProviderQuotaBarsForModels(context.Background(), authID, []QuotaReserveBar{
		{RemainingPercent: 2.0, ResetAt: newReset},
	}, []string{model})
	if err != nil {
		t.Fatalf("ApplyProviderQuotaBarsForModels: %v", err)
	}
	if !changed {
		t.Fatalf("expected cooldown to clear when reset window advanced")
	}
}

func TestCooldownErrorCausePropagation(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	resetAt := now.Add(48 * time.Hour)

	t.Run("antigravity attempt preserves model cooldown cause", func(t *testing.T) {
		a := &Auth{
			ID:       "ag-cooldown-cause",
			Provider: "antigravity",
			Status:   StatusActive,
			ModelStates: map[string]*ModelState{
				"gemini-4-neon": {
					Status:         StatusError,
					Unavailable:    true,
					NextRetryAfter: resetAt,
					Quota: QuotaState{
						Exceeded:      true,
						Reason:        "quota",
						NextRecoverAt: resetAt,
					},
					UpdatedAt: now,
				},
			},
		}
		err := CheckAntigravityTargetModel(context.Background(), a, "gemini-4-neon", now, false)
		if err == nil {
			t.Fatal("expected cooldown error")
		}
		got := failureclass.Classify(failureclass.Input{Status: 503, ExecutorType: "auth-selection", Body: err.Error()})
		if got != "cached.quota_exhausted" {
			t.Fatalf("Classify(%q) = %q, want cached.quota_exhausted", err.Error(), got)
		}
	})

	t.Run("selector preserves candidate cooldown cause", func(t *testing.T) {
		a := &Auth{
			ID:       "claude-cooldown-cause",
			Provider: "claude",
			Status:   StatusActive,
			ModelStates: map[string]*ModelState{
				"claude-opus-5-5": {
					Status:         StatusError,
					Unavailable:    true,
					NextRetryAfter: resetAt,
					LastError: &Error{
						Code:       "rate_limit_error",
						HTTPStatus: http.StatusTooManyRequests,
						Message:    "This request would exceed your account's rate limit.",
					},
					Quota: QuotaState{
						Exceeded:      true,
						Reason:        "quota",
						NextRecoverAt: resetAt,
					},
					UpdatedAt: now,
				},
			},
		}
		_, err := getAvailableAuthsWithPriorityModeForRequest(context.Background(), []*Auth{a}, "claude", "claude-opus-5-5", now, false)
		if err == nil {
			t.Fatal("expected cooldown error")
		}
		got := failureclass.Classify(failureclass.Input{Status: 503, ExecutorType: "auth-selection", Body: err.Error()})
		if got != "cached.quota_exhausted" {
			t.Fatalf("Classify(%q) = %q, want cached.quota_exhausted", err.Error(), got)
		}
	})

	t.Run("reserve-held pool cooldown does not wrap auth_not_found", func(t *testing.T) {
		authID := "claude-reserve-cause"
		model := "claude-opus-5-5"
		a := &Auth{
			ID:         authID,
			Provider:   "claude",
			Status:     StatusActive,
			Attributes: map[string]string{AttributeQuotaReserve: `{"weekly":10}`},
		}
		m := NewManager(nil, nil, nil)
		m.RegisterExecutor(&customStreamMockExecutor{identifier: "claude"})
		if _, err := m.Register(context.Background(), a); err != nil {
			t.Fatalf("Register: %v", err)
		}
		registry.GetGlobalRegistry().RegisterClient(authID, "claude", []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(authID) })

		m.ApplyQuotaReserveBars(a, []QuotaReserveBar{{
			ID:               "weekly",
			RemainingPercent: 5,
			ResetAt:          resetAt,
		}})

		authNotFound := &Error{Code: "auth_not_found", Message: "no auth available"}
		wrapped := m.annotatePoolCooldownTerminalErrorAt(
			context.Background(),
			[]string{"claude"},
			model,
			cliproxyexecutor.Options{},
			authNotFound,
			time.Time{},
			now,
		)
		var cooldown *modelCooldownError
		if !errors.As(wrapped, &cooldown) || cooldown == nil {
			t.Fatalf("wrapped = %T (%v), want *modelCooldownError", wrapped, wrapped)
		}
		if strings.Contains(wrapped.Error(), "auth_not_found") {
			t.Fatalf("reserve cooldown wrapped auth_not_found: %s", wrapped.Error())
		}
		got := failureclass.Classify(failureclass.Input{Status: 503, ExecutorType: "auth-selection", Body: wrapped.Error()})
		if got != "cached.quota_exhausted" {
			t.Fatalf("Classify(%q) = %q, want cached.quota_exhausted", wrapped.Error(), got)
		}
	})
}
