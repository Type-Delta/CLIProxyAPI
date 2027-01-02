package auth

import (
	"fmt"
	"strconv"
	"strings"
)

// GSRAllowanceTier is a provider-neutral ordinal used only by greedy-soonest-recovery.
// It deliberately does not represent a provider's raw quota total.
type GSRAllowanceTier uint8

const (
	GSRAllowanceUnknown GSRAllowanceTier = iota
	GSRAllowanceStandard
	GSRAllowancePro
	GSRAllowancePremium
	GSRAllowanceMax
	GSRAllowanceElite
)

// GSRAllowanceTierForAuth returns the configured or provider-reported allowance
// class. Unknown and free credentials retain the neutral base multiplier.
func GSRAllowanceTierForAuth(auth *Auth, provider string) GSRAllowanceTier {
	tier, _ := GSRAllowanceTierForAuthWithSource(auth, provider)
	return tier
}

// GSRAllowanceTierForAuthWithSource also identifies the winning tier input.
func GSRAllowanceTierForAuthWithSource(auth *Auth, provider string) (GSRAllowanceTier, string) {
	if auth != nil {
		if resolvedProvider := QuotaRecoveryProviderForAuth(auth); resolvedProvider != "" || strings.TrimSpace(auth.Attributes["usage_probe"]) != "" {
			provider = resolvedProvider
		}
	}
	tier, source, _ := gsrAllowanceDetails(auth, provider)
	return tier, source
}

func gsrAllowanceDetails(auth *Auth, provider string) (GSRAllowanceTier, string, int64) {
	if auth == nil {
		return GSRAllowanceUnknown, "", 1
	}
	provider = strings.ToLower(strings.TrimSpace(provider))
	if strings.Contains(provider, "zai") {
		provider = "zai"
	}
	if strings.Contains(provider, "opencode") {
		provider = "opencode-go"
	}
	for _, raw := range []string{
		auth.Attributes["gsr_tier"],
		auth.Attributes["gsr-tier"],
		stringMetadata(auth.Metadata, "gsr_tier"),
		stringMetadata(auth.Metadata, "gsr-tier"),
	} {
		if tier, ok := parseGSRAllowanceTier(provider, raw); ok {
			return tier, "override", gsrAllowanceMultiplier(tier)
		}
	}
	planInputs := []struct {
		raw    string
		source string
	}{
		{raw: auth.Attributes["plan_type"], source: "plan"},
		{raw: stringMetadata(auth.Metadata, "plan_type"), source: "plan"},
		{raw: auth.Attributes["paid_tier"], source: "plan"},
		{raw: stringMetadata(auth.Metadata, "paid_tier"), source: "plan"},
		{raw: tierSignal(auth.Quota.Signals, provider), source: "signal"},
	}
	for _, input := range planInputs {
		if tier, ok := parseGSRProviderPlan(provider, input.raw); ok {
			multiplier := gsrPlanMultiplier(provider, input.raw, tier)
			return tier, input.source, multiplier
		}
	}
	return GSRAllowanceUnknown, "", 1
}

func gsrPlanMultiplier(provider, raw string, tier GSRAllowanceTier) int64 {
	plan := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(raw)), "plan_")
	switch provider {
	case "codex":
		switch plan {
		case "plus", "team", "business", "self_serve_business_usage_based":
			return 1
		case "prolite", "pro-lite", "pro_lite", "pro-100", "pro100", "self_serve_business_prolite":
			return 10
		case "pro", "pro-200", "pro200":
			return 20
		case "promax", "pro-max", "pro_max", "pro max", "pro-500", "pro500":
			return 50
		}
	case "claude":
		switch plan {
		case "pro":
			return 1
		case "max", "max5", "max_5x", "max-5x", "default_claude_max_5x", "team":
			return 5
		case "ultra", "max20", "max_20x", "max-20x", "default_claude_max_20x":
			return 10
		}
	case "zai":
		switch plan {
		case "lite", "standard":
			return 1
		case "pro", "premium":
			return 6
		case "max", "ultra":
			return 14
		}
	case "antigravity":
		switch plan {
		case "free", "free-tier", "free_tier", "freetier":
			return 0
		case "pro", "g1-pro-tier", "standard-tier":
			return 1
		case "ultra-lite", "ultra_lite", "ultralite", "g1-ultra-lite-tier":
			return 6
		case "ultra", "g1-ultra-tier":
			return 25
		}
	}
	return gsrAllowanceMultiplier(tier)
}

func parseGSRProviderPlan(provider, raw string) (GSRAllowanceTier, bool) {
	normalized := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(raw)), "plan_")
	if normalized == "" {
		return GSRAllowanceUnknown, false
	}
	if normalized == "unknown" || normalized == "free" {
		return GSRAllowanceUnknown, true
	}
	if strings.Contains(normalized, "enterprise") {
		return GSRAllowanceElite, true
	}
	switch provider {
	case "codex":
		switch normalized {
		// Pro 100, Pro 200, and Pro 500 give 10x, 20x, and 50x Plus usage.
		case "promax", "pro-max", "pro_max", "pro max", "pro-500", "pro500":
			return GSRAllowanceElite, true
		case "pro", "pro-200", "pro200":
			return GSRAllowanceMax, true
		case "prolite", "pro-lite", "pro_lite", "pro-100", "pro100", "self_serve_business_prolite":
			return GSRAllowancePremium, true
		case "team", "business", "self_serve_business_usage_based":
			return GSRAllowancePro, true
		case "plus":
			return GSRAllowanceStandard, true
		}
	case "claude":
		switch {
		// Ultra (formerly Max 20x) still reports a max_20x rate-limit tier.
		case strings.Contains(normalized, "max") || strings.Contains(normalized, "ultra"):
			return GSRAllowanceMax, true
		case strings.Contains(normalized, "team") || strings.Contains(normalized, "business"):
			return GSRAllowancePremium, true
		case strings.Contains(normalized, "pro"):
			return GSRAllowancePro, true
		}
	case "zai":
		switch normalized {
		case "lite", "standard":
			return GSRAllowanceStandard, true
		case "pro", "premium":
			return GSRAllowancePremium, true
		case "max", "ultra":
			return GSRAllowanceMax, true
		}
	case "opendesign":
		switch normalized {
		case "go":
			return GSRAllowanceStandard, true
		case "plus":
			return GSRAllowancePro, true
		case "pro":
			return GSRAllowancePremium, true
		case "max":
			return GSRAllowanceMax, true
		case "free", "unknown":
			return GSRAllowanceUnknown, true
		}
	case "kiro":
		normalized = strings.TrimSpace(strings.TrimPrefix(normalized, "kiro"))
		switch normalized {
		case "free", "unknown":
			return GSRAllowanceUnknown, true
		case "pro":
			return GSRAllowancePro, true
		case "pro+", "pro plus", "proplus":
			return GSRAllowancePremium, true
		case "power":
			return GSRAllowanceMax, true
		}
	case "antigravity":
		switch normalized {
		case "free", "free-tier", "free_tier", "freetier", "unknown":
			return GSRAllowanceUnknown, true
		case "pro", "g1-pro-tier", "standard-tier":
			return GSRAllowancePro, true
		case "ultra-lite", "ultra_lite", "ultralite", "g1-ultra-lite-tier":
			return GSRAllowancePremium, true
		case "ultra", "g1-ultra-tier":
			return GSRAllowanceMax, true
		}
	default:
		if strings.Contains(normalized, "max") {
			return GSRAllowanceMax, true
		}
		if strings.Contains(normalized, "premium") || strings.Contains(normalized, "pro") {
			return GSRAllowancePro, true
		}
		if normalized == "standard" || normalized == "plus" || normalized == "lite" || normalized == "go" {
			return GSRAllowanceStandard, true
		}
	}
	return GSRAllowanceUnknown, false
}

func stringMetadata(metadata map[string]any, key string) string {
	if metadata == nil {
		return ""
	}
	value, ok := metadata[key]
	if !ok {
		return ""
	}
	return fmt.Sprint(value)
}

func tierSignal(signals map[string]string, provider string) string {
	if value := signals[provider+"_plan_type"]; value != "" {
		return value
	}
	for key, value := range signals {
		lower := strings.ToLower(strings.TrimSpace(key))
		if lower == "x-codex-plan-type" || lower == "plan_type" ||
			strings.HasSuffix(lower, "-plan-type") || strings.HasSuffix(lower, "_plan_type") ||
			strings.HasSuffix(lower, "-gsr-tier") || strings.HasSuffix(lower, "_gsr_tier") {
			return value
		}
	}
	return ""
}

func parseGSRAllowanceTier(provider, raw string) (GSRAllowanceTier, bool) {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	if normalized == "" {
		return GSRAllowanceUnknown, false
	}
	if numeric, errParse := strconv.Atoi(normalized); errParse == nil && numeric >= 0 && numeric <= int(GSRAllowanceElite) {
		return GSRAllowanceTier(numeric), true
	}
	if normalized == "unknown" || normalized == "free" {
		return GSRAllowanceUnknown, true
	}
	if normalized == "standard" {
		return GSRAllowanceStandard, true
	}
	if normalized == "pro" {
		return GSRAllowancePro, true
	}
	if normalized == "premium" {
		return GSRAllowancePremium, true
	}
	if normalized == "max" {
		return GSRAllowanceMax, true
	}
	if normalized == "elite" {
		return GSRAllowanceElite, true
	}
	return GSRAllowanceUnknown, false
}

func gsrAllowanceMultiplier(tier GSRAllowanceTier) int64 {
	switch tier {
	case GSRAllowanceStandard:
		return 2
	case GSRAllowancePro:
		return 4
	case GSRAllowancePremium:
		return 6
	case GSRAllowanceMax:
		return 8
	case GSRAllowanceElite:
		return 12
	default:
		return 1
	}
}

func multiplyGSRWeight(weight, multiplier int64) int64 {
	if weight <= 0 || multiplier <= 0 {
		return 0
	}
	if weight > int64(^uint64(0)>>1)/multiplier {
		return int64(^uint64(0) >> 1)
	}
	return weight * multiplier
}
