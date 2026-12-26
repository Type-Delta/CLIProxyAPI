package failureclass

import "testing"

func TestClassifyProductionSamples(t *testing.T) {
	tests := []struct {
		name string
		in   Input
		want string
	}{
		{"codex overload", Input{Status: 200, Body: `{"error":{"code":"server_is_overloaded"}}`}, "provider.overloaded"},
		{"stream peer", Input{Status: 200, Body: "stream error: stream ID 1; INTERNAL_ERROR; received from peer"}, "provider.overloaded"},
		{"incomplete sse", Input{Status: 200, Body: "incomplete SSE data frame"}, "provider.overloaded"},
		{"429 capacity", Input{Status: 429, Body: "The inference service is overloaded"}, "provider.overloaded"},
		{"503 route capacity", Input{Status: 503, Body: "[code=upstream_rate_limited] Service is busy"}, "provider.overloaded"},
		{"route rate", Input{Status: 429, Body: `{"code":"route_rate_limit_exceeded"}`}, "provider.rate_limited"},
		{"quota", Input{Status: 429, Body: "Individual quota reached"}, "provider.quota_exhausted"},
		{"balance", Input{Status: 402, Body: `{"code":"insufficient_balance"}`}, "provider.quota_exhausted"},
		{"auth", Input{Status: 401, Body: "OAuth access token has been revoked"}, "provider.auth_rejected"},
		{"gateway", Input{Status: 502, Body: "<html>bad gateway</html>"}, "provider.unavailable"},
		{"timeout", Input{Status: 504}, "provider.timeout"},
		{"model unavailable", Input{Status: 404, Body: "NOT_FOUND"}, "provider.model_unavailable"},
		{"dns", Input{Body: "lookup chatgpt.com: server misbehaving"}, "cpa.network"},
		{"connection", Input{Body: "write: connection reset by peer"}, "provider.connection"},
		{"context", Input{Status: 400, Body: "maximum context length exceeded"}, "client.context_length"},
		{"payload", Input{Status: 413}, "client.payload_too_large"},
		{"policy", Input{Status: 400, Body: "safety system refusal"}, "client.content_policy"},
		{"invalid", Input{Status: 400, Body: "malformed JSON"}, "client.invalid_request"},
		{"unsupported", Input{Status: 400, Body: `level "minimal" not supported`}, "client.unsupported_parameter"},
		{"safeguard", Input{Status: 403, Body: "Claude OAuth safeguard rejected"}, "client.safeguard_rejected"},
		{"safeguard outbound format", Input{Status: 403, Body: "Claude OAuth safeguard rejected outbound request: Claude Code OAuth request has invalid messages"}, "client.safeguard_rejected"},
		{"safeguard envelope", Input{Status: 403, Body: `{"error":{"code":"antigravity_oauth_safeguard_rejected","type":"permission_error","message":"Antigravity OAuth safeguard blocked this request: incoming User-Agent is not allowed"}}`}, "client.safeguard_rejected"},
		{"safeguard message envelope", Input{Status: 403, Body: `{"error":{"type":"permission_error","message":"Claude OAuth safeguard expects X-App to be 'cli'; received \"\"."}}`}, "client.safeguard_rejected"},
		{"safeguard without capture", Input{Status: 503, Body: "Claude OAuth safeguard requires a current Claude Code capture, but CPA does not have a private one."}, "cpa.safeguard_failed"},
		{"safeguard with broken capture", Input{Status: 503, Body: "Claude OAuth safeguard has an invalid private Claude Code reference because it lacks User-Agent."}, "cpa.safeguard_failed"},
		{"safeguard without Antigravity reference", Input{Status: 503, Body: "Antigravity OAuth safeguard is enabled, but CPA has no valid private reference."}, "cpa.safeguard_failed"},
		{"safeguard destination", Input{Status: 403, Body: "Claude OAuth safeguard rejected the upstream destination"}, "cpa.safeguard_failed"},
		{"safeguard project", Input{Status: 403, Body: "Antigravity OAuth safeguard blocked this request: the outbound project must match the selected credential"}, "cpa.safeguard_failed"},
		{"missing session", Input{Status: 400, Body: "MissingSessionID"}, "cpa.upstream_request_invalid"},
		{"interrupted", Input{Status: 500, Body: "context canceled", UpstreamSent: true}, "cpa.interrupted"},
		{"auth unavailable", Input{Status: 503, Body: "auth_unavailable: no auth available"}, "cpa.credential_unavailable"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(tc.in); got != tc.want {
				t.Fatalf("Classify() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestNormalizeAndHealth(t *testing.T) {
	for legacy, want := range map[string]string{"rate_limited": "provider.overloaded", "upstream_unavailable": "provider.unavailable", "upstream_rejected": "provider.other", "transport_failure": "cpa.network", "auth_unavailable": "cached.other"} {
		if got := Normalize(legacy); got != want {
			t.Errorf("Normalize(%q) = %q, want %q", legacy, got, want)
		}
	}
	if !CountsAgainstHealth("provider.overloaded") || !CountsAgainstHealth("cpa.network") || CountsAgainstHealth("client.invalid_request") || CountsAgainstHealth("cached.other") {
		t.Fatal("health categories incorrect")
	}
}

func TestClassifyCachedCooldown(t *testing.T) {
	cases := []struct{ body, want string }{
		{"model_cooldown last_upstream_error: 429 route_rate_limit_exceeded", "cached.rate_limited"},
		{"model_cooldown last_upstream_error: Individual quota reached", "cached.quota_exhausted"},
		{"session_absolute_auth_unavailable last_upstream_error: credential is disabled", "cpa.credential_unavailable"},
		{"model_cooldown", "cached.other"},
	}
	for _, tc := range cases {
		if got := Classify(Input{Body: tc.body}); got != tc.want {
			t.Errorf("Classify(%q) = %q, want %q", tc.body, got, tc.want)
		}
	}
}

func TestClassifyStatusAndEvidencePrecedence(t *testing.T) {
	cases := []struct {
		name string
		in   Input
		want string
	}{
		{"capacity status", Input{Status: 429}, "provider.overloaded"},
		{"cloudflare capacity", Input{Status: 529}, "provider.overloaded"},
		{"request timeout", Input{Status: 408}, "provider.timeout"},
		{"upstream key", Input{UpstreamStatus: 401, Body: "invalid_api_key", UpstreamSent: true}, "provider.auth_rejected"},
		{"dial timeout", Input{Body: "dial tcp 10.0.0.1:443: i/o timeout"}, "cpa.network"},
		{"read timeout", Input{Body: "read tcp 10.0.0.1:443: i/o timeout", UpstreamSent: true}, "provider.timeout"},
		{"quota variant", Input{Status: 429, Body: "usage_limit_reached"}, "provider.quota_exhausted"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(tc.in); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestClassifyCPAProviderBoundary(t *testing.T) {
	tests := []struct {
		name string
		in   Input
		want string
	}{
		{name: "codex usage limit is provider quota", in: Input{Status: 429, Body: `{"error":{"type":"usage_limit_reached","message":"The usage limit has been reached"}}`, UpstreamSent: true}, want: "provider.quota_exhausted"},
		{name: "CPA API key limit is client", in: Input{Status: 429, Body: `{"error":{"code":"usage_limit_exceeded","message":"usage limit exceeded: requests limit of 10 reached"}}`}, want: "client.key_limit_reached"},
		{name: "provider internal error is unavailable", in: Input{UpstreamStatus: 500, Body: `{"error":{"type":"server_error","message":"internal error"}}`, UpstreamSent: true}, want: "provider.unavailable"},
		{name: "unmatched CPA internal text has no upstream", in: Input{Status: 500, Body: "internal error"}, want: "cpa.internal"},
		{name: "CPA internal code is internal", in: Input{Status: 500, Body: `{"error":{"type":"server_error","code":"internal_server_error","message":"failed to build response"}}`}, want: "cpa.internal"},
		{name: "upstream auth unavailable is rejected", in: Input{UpstreamStatus: 401, Body: `{"error":{"type":"authentication_error","code":"auth_unavailable"}}`, UpstreamSent: true}, want: "provider.auth_rejected"},
		{name: "CPA auth unavailable has no upstream", in: Input{Code: "auth_unavailable", Body: "no auth available"}, want: "cpa.credential_unavailable"},
		{name: "plain policy words do not classify", in: Input{UpstreamStatus: 400, Body: "policy violation", UpstreamSent: true}, want: "provider.other"},
		{name: "structured policy code classifies", in: Input{UpstreamStatus: 400, Body: `{"error":{"code":"misalignment_policy_violation","message":"blocked"}}`, UpstreamSent: true}, want: "client.content_policy"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(tc.in); got != tc.want {
				t.Fatalf("Classify() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestClassifyNestedLastUpstreamError(t *testing.T) {
	tests := []struct {
		name, body, want string
	}{
		{name: "nested object", body: `{"code":"model_cooldown","last_upstream_error":{"error":{"code":"route_rate_limit_exceeded","message":"rate limit"}}}`, want: "cached.rate_limited"},
		{name: "escaped JSON", body: `{"code":"model_cooldown","last_upstream_error":"{\"error\":{\"code\":\"usage_limit_reached\",\"message\":\"quota\"}}"}`, want: "cached.quota_exhausted"},
		{name: "stored client error is residue", body: `{"code":"model_cooldown","last_upstream_error":{"error":{"type":"invalid_request_error","message":"bad input"}}}`, want: "cached.other"},
		{name: "stored CPA error is residue", body: `model_cooldown last_upstream_error: {"code":"auth_unavailable","message":"no auth available"}`, want: "cached.credential_unavailable"},
		{name: "disabled credential remains CPA state", body: `{"code":"model_cooldown","last_upstream_error":"credential is disabled"}`, want: "cpa.credential_unavailable"},
		{name: "missing stored error", body: `{"code":"model_cooldown","message":"cooling"}`, want: "cached.other"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(Input{Body: tc.body}); got != tc.want {
				t.Fatalf("Classify() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestClassifyStatusFallbacks(t *testing.T) {
	tests := []struct {
		name string
		in   Input
		want string
	}{
		{name: "bare 429", in: Input{UpstreamStatus: 429, UpstreamSent: true}, want: "provider.overloaded"},
		{name: "bare 529", in: Input{UpstreamStatus: 529, UpstreamSent: true}, want: "provider.overloaded"},
		{name: "bare 504", in: Input{UpstreamStatus: 504, UpstreamSent: true}, want: "provider.timeout"},
		{name: "unknown upstream 400", in: Input{UpstreamStatus: 400, UpstreamSent: true}, want: "provider.other"},
		{name: "CPA 400", in: Input{Status: 400}, want: "client.invalid_request"},
		{name: "dial DNS", in: Input{Body: "dial tcp: lookup provider.invalid: no such host"}, want: "cpa.network"},
		{name: "read timeout", in: Input{Body: "read tcp 10.0.0.1:443: i/o timeout", UpstreamSent: true}, want: "provider.timeout"},
		{name: "reset after dial", in: Input{Body: "read: connection reset by peer", UpstreamSent: true}, want: "provider.connection"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(tc.in); got != tc.want {
				t.Fatalf("Classify() = %q, want %q", got, tc.want)
			}
		})
	}
}
