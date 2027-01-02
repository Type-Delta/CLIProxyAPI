package auth

import (
	"testing"
	"time"
)

func TestGSRAllowanceTierForAuth(t *testing.T) {
	tests := []struct {
		provider string
		value    string
		want     GSRAllowanceTier
	}{
		{provider: "codex", value: "free", want: GSRAllowanceUnknown},
		{provider: "codex", value: "plus", want: GSRAllowanceStandard},
		{provider: "codex", value: "prolite", want: GSRAllowancePremium},
		{provider: "codex", value: "pro", want: GSRAllowanceMax},
		{provider: "codex", value: "promax", want: GSRAllowanceElite},
		{provider: "codex", value: "pro max", want: GSRAllowanceElite},
		{provider: "claude", value: "pro", want: GSRAllowancePro},
		{provider: "claude", value: "max", want: GSRAllowanceMax},
		{provider: "claude", value: "ultra", want: GSRAllowanceMax},
		{provider: "zai", value: "lite", want: GSRAllowanceStandard},
		{provider: "opencode-go", value: "", want: GSRAllowanceUnknown},
		{provider: "kiro", value: "KIRO FREE", want: GSRAllowanceUnknown},
		{provider: "kiro", value: "KIRO PRO", want: GSRAllowancePro},
		{provider: "kiro", value: "KIRO PRO+", want: GSRAllowancePremium},
		{provider: "kiro", value: "KIRO PRO PLUS", want: GSRAllowancePremium},
		{provider: "kiro", value: "KIRO PROPLUS", want: GSRAllowancePremium},
		{provider: "kiro", value: "KIRO POWER", want: GSRAllowanceMax},
		{provider: "antigravity", value: "free-tier", want: GSRAllowanceUnknown},
		{provider: "antigravity", value: "g1-pro-tier", want: GSRAllowancePro},
		{provider: "antigravity", value: "g1-ultra-lite-tier", want: GSRAllowancePremium},
		{provider: "antigravity", value: "ultra-lite", want: GSRAllowancePremium},
		{provider: "antigravity", value: "g1-ultra-tier", want: GSRAllowanceMax},
		{provider: "antigravity", value: "ultra", want: GSRAllowanceMax},
	}
	for _, test := range tests {
		auth := &Auth{Provider: test.provider, Attributes: map[string]string{"plan_type": test.value}}
		if got := GSRAllowanceTierForAuth(auth, test.provider); got != test.want {
			t.Fatalf("%s/%s tier = %d, want %d", test.provider, test.value, got, test.want)
		}
	}
}

func TestGSRAllowanceAntigravityPaidTierAndMultipliers(t *testing.T) {
	tests := []struct {
		paidTier   string
		wantTier   GSRAllowanceTier
		wantSource string
		wantMult   int64
	}{
		{paidTier: "free-tier", wantTier: GSRAllowanceUnknown, wantSource: "plan", wantMult: 0},
		{paidTier: "mystery-tier", wantTier: GSRAllowanceUnknown, wantSource: "", wantMult: 1},
		{paidTier: "g1-pro-tier", wantTier: GSRAllowancePro, wantSource: "plan", wantMult: 1},
		{paidTier: "g1-ultra-lite-tier", wantTier: GSRAllowancePremium, wantSource: "plan", wantMult: 6},
		{paidTier: "g1-ultra-tier", wantTier: GSRAllowanceMax, wantSource: "plan", wantMult: 25},
	}
	for _, test := range tests {
		auth := &Auth{Provider: "antigravity", Metadata: map[string]any{"paid_tier": test.paidTier}}
		tier, source, mult := gsrAllowanceDetails(auth, "antigravity")
		if tier != test.wantTier || source != test.wantSource || mult != test.wantMult {
			t.Fatalf("antigravity paid_tier=%s -> (%d, %q, %d), want (%d, %q, %d)", test.paidTier, tier, source, mult, test.wantTier, test.wantSource, test.wantMult)
		}
	}

	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	resetTime := now.Add(24 * time.Hour)
	resetAt := resetTime.Format(time.RFC3339)
	mkAuth := func(id, paidTier string, remaining *float64) *Auth {
		quota := QuotaState{
			ObservedAt: now,
			Signals:    map[string]string{"gemini_weekly_reset_at": resetAt},
		}
		if remaining != nil {
			quota.SetGSRQuotaWindows("antigravity", []QuotaReserveBar{{
				ID:               "gemini-weekly",
				RemainingPercent: *remaining,
				ResetAt:          resetTime,
			}})
		}
		return &Auth{
			ID:       id,
			Provider: "antigravity",
			Metadata: map[string]any{"paid_tier": paidTier},
			Quota:    quota,
		}
	}
	full := 100.0
	freeObserved := mkAuth("free-obs", "free-tier", &full)
	freeUnobserved := mkAuth("free-unobs", "free-tier", nil)
	unknownObserved := mkAuth("unknown-obs", "mystery-tier", &full)
	proObserved := mkAuth("pro-obs", "g1-pro-tier", &full)
	ultraObserved := mkAuth("ultra-obs", "g1-ultra-tier", &full)

	_, weights, err := greedySoonestRecoveryWeights([]*Auth{freeObserved, freeUnobserved, unknownObserved, proObserved, ultraObserved}, "antigravity", "gemini-2.5-pro", now, defaultGreedySoonestRecoveryHalfLife)
	if err != nil {
		t.Fatalf("greedySoonestRecoveryWeights error: %v", err)
	}
	// Known free-tier gets 0x multiplier (minimum quota weight 1 when observed, 0 when unobserved)
	// while unknown plan stays neutral 1x (same as Pro) and Ultra gets 25x.
	if weights[freeObserved.ID] >= weights[unknownObserved.ID] {
		t.Fatalf("free observed weight %d should be strictly less than unknown weight %d", weights[freeObserved.ID], weights[unknownObserved.ID])
	}
	if weights[freeUnobserved.ID] >= weights[unknownObserved.ID] {
		t.Fatalf("free unobserved weight %d should be strictly less than unknown weight %d", weights[freeUnobserved.ID], weights[unknownObserved.ID])
	}
	if weights[unknownObserved.ID] != weights[proObserved.ID] {
		t.Fatalf("unknown weight %d != pro weight %d", weights[unknownObserved.ID], weights[proObserved.ID])
	}
	if weights[ultraObserved.ID] <= weights[proObserved.ID]*20 {
		t.Fatalf("ultra weight %d should be ~25x pro weight %d", weights[ultraObserved.ID], weights[proObserved.ID])
	}
}

func TestGSRAllowanceTierForAuthKiroPlanSignal(t *testing.T) {
	auth := &Auth{Provider: "kiro", Quota: QuotaState{Signals: map[string]string{"kiro_plan_type": "KIRO POWER"}}}
	if got := GSRAllowanceTierForAuth(auth, "kiro"); got != GSRAllowanceMax {
		t.Fatalf("Kiro plan signal tier = %d, want max", got)
	}
}

func TestGSRAllowanceOverrideWins(t *testing.T) {
	auth := &Auth{Provider: "codex", Attributes: map[string]string{"plan_type": "free", "gsr_tier": "max"}}
	if got := GSRAllowanceTierForAuth(auth, "codex"); got != GSRAllowanceMax {
		t.Fatalf("override tier = %d, want max", got)
	}
}

func TestGSRAllowanceUnknownIsNeutral(t *testing.T) {
	if got := gsrAllowanceMultiplier(GSRAllowanceUnknown); got != 1 {
		t.Fatalf("unknown multiplier = %d, want neutral 1", got)
	}
}
