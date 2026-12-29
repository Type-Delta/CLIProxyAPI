package failureclass

import (
	"slices"
	"testing"
)

// Bodies are the auth-selection messages observed in production, shortened.
func TestClassifyCooldownReplaysByStoredError(t *testing.T) {
	cooldown := func(last string) string {
		return `model_cooldown: {"error":{"code":"model_cooldown","last_upstream_error":"` + last + `","message":"All credentials for model m are cooling down via provider p (last error: ` + last + `)","model":"m","provider":"p","reset_seconds":60}}`
	}
	unavailable := func(last string) string {
		return "auth_unavailable: auth_unavailable: no auth available (providers=p, model=m; last upstream error: " + last + ")"
	}
	tests := []struct{ body, want string }{
		{cooldown("quota"), "cached.quota_exhausted"},
		{cooldown("quota exhausted"), "cached.quota_exhausted"},
		{cooldown("usage_limit_reached: The usage limit has been reached"), "cached.quota_exhausted"},
		{cooldown("GoUsageLimitError: OpenCode Go usage limit reached (weekly, resets in 3 days)"), "cached.quota_exhausted"},
		{cooldown("1308: Usage limit reached for 5 hour. Your limit will reset later"), "cached.quota_exhausted"},
		{cooldown("credential_quota"), "cached.quota_exhausted"},
		{cooldown("rate_limit_error: This request would exceed your account\u0027s rate limit."), "cached.quota_exhausted"},
		{cooldown("1305: The service may be temporarily overloaded, please try again later"), "cached.overloaded"},
		{cooldown("auth_not_found: no auth available"), "cached.credential_unavailable"},
		{`model_cooldown: {"error":{"code":"model_cooldown","message":"All credentials for model m are cooling down via provider p","model":"m"}}`, "cached.other"},
		{unavailable("server_is_overloaded: Our servers are currently overloaded. Please try again later."), "cached.overloaded"},
		{unavailable("rate_limit_exceeded: Our servers are currently overloaded. Please try again later."), "cached.overloaded"},
		{unavailable("route_rate_limit_exceeded: Rate limit exceeded"), "cached.rate_limited"},
		{unavailable("quota exhausted"), "cached.quota_exhausted"},
		{unavailable("quota exhausted") + "; check Claude auth/key session and cooldown state", "cached.quota_exhausted"},
		{unavailable("[code=insufficient_balance] Coding Plan quota is exhausted and wallet balance is insufficient."), "cached.quota_exhausted"},
		{unavailable("You have reached the limit."), "cached.quota_exhausted"},
		{unavailable("permission_error: OAuth authentication is currently not allowed"), "cached.service_denied"},
		{unavailable(`unauthorized: token: [REDACTED] "error_description": "account_on_hold"`), "cached.service_denied"},
		{unavailable("<!DOCTYPE html><title>example | 524: A timeout occurred</title>"), "cached.timeout"},
		{unavailable("upstream_error: Upstream model service failed"), "cached.unavailable"},
		{unavailable("<!DOCTYPE html>\n<html lang=\"en\">"), "cached.other"},
		{unavailable("not_found_error: model: m"), "cached.model_unavailable"},
		{"auth_not_found: auth_not_found: no auth available (providers=p, model=m)", "cpa.credential_unavailable"},
		{"auth_unavailable: auth_unavailable: no auth available (providers=p, model=m)", "cpa.credential_unavailable"},
	}
	for _, test := range tests {
		got := Classify(Input{Status: 503, ExecutorType: "auth-selection", Body: test.body})
		if got != test.want {
			t.Errorf("%s = %s, want %s", test.body, got, test.want)
		}
		if !slices.Contains(All(), got) {
			t.Errorf("%s is not a declared class", got)
		}
	}
}

// Providers wrap billing, account and capacity failures in client error types.
func TestClassifyBlamesTheRightParty(t *testing.T) {
	upstream := func(status int, body string) Input {
		return Input{Status: status, UpstreamStatus: status, UpstreamSent: true, FailureHop: "provider_to_cpa", Body: body}
	}
	local := func(status int, body string) Input {
		return Input{Status: status, ExecutorType: "cpa", FailureHop: "client_to_cpa", Body: body}
	}
	tests := []struct {
		in   Input
		want string
	}{
		{upstream(400, `{"type":"error","error":{"type":"invalid_request_error","message":"Your credit balance is too low to access the Anthropic API."}}`), "provider.quota_exhausted"},
		{upstream(402, `{"error":{"message":"Insufficient Balance","type":"unknown_error","code":"invalid_request_error"}}`), "provider.quota_exhausted"},
		{upstream(400, `{"error":{"message":"Billing hard limit has been reached","type":"invalid_request_error","code":"billing_hard_limit_reached"}}`), "provider.quota_exhausted"},
		{upstream(401, `{"error":{"message":"You have insufficient permissions. Missing scopes: model.request","type":"invalid_request_error"}}`), "provider.auth_rejected"},
		{upstream(403, `{"error":{"message":"Country, region, or territory not supported","code":"unsupported_country_region_territory","type":"request_forbidden"}}`), "provider.service_denied"},
		{upstream(503, `{"error":{"message":"The engine is currently overloaded, please try again later","type":"invalid_request_error"}}`), "provider.overloaded"},
		{upstream(200, `{"type":"error","error":{"details":null,"type":"overloaded_error","message":"Overloaded"}}`), "provider.overloaded"},
		{upstream(503, `{"error":{"code":503,"message":"No capacity available for model example on the server","status":"UNAVAILABLE"}}`), "provider.overloaded"},
		{upstream(500, `{"error":{"message":"rpc error: context canceled"}}`), "provider.unavailable"},
		{upstream(502, `dial tcp 10.0.0.1:443: connect: connection refused`), "provider.unavailable"},
		{upstream(400, `{"error":{"code":400,"message":"API key not valid. Please pass a valid API key.","status":"INVALID_ARGUMENT"}}`), "provider.auth_rejected"},
		{upstream(400, `{"error":{"code":400,"message":"Invalid value at 'contents'","status":"INVALID_ARGUMENT"}}`), "client.invalid_request"},
		{upstream(400, `{"error":{"code":400,"message":"The input token count (1200000) exceeds the maximum number of tokens allowed (1048576).","status":"INVALID_ARGUMENT"}}`), "client.context_length"},
		{upstream(400, `{"object":"error","message":"messages must not be empty","type":"BadRequestError","code":400}`), "client.invalid_request"},
		{upstream(400, `{"detail":"Unsupported parameter: foo"}`), "client.unsupported_parameter"},
		{upstream(422, `{"detail":[{"loc":["body","messages"],"msg":"field required"}]}`), "client.invalid_request"},
		{upstream(500, `{"error":{"message":"provider failed while quoting user text: maximum context length was mentioned"}}`), "provider.unavailable"},
		{upstream(500, `{"error":{"code":"context_length_exceeded","message":"too long"}}`), "client.context_length"},
		{local(400, `{"error":"validation failed while quoting user text: usage limit reached"}`), "client.invalid_request"},
		{local(500, ""), "cpa.internal"},
		{local(500, `{"error":"Authentication service error"}`), "cpa.internal"},
		{local(401, `{"error":"Invalid API key"}`), "client.invalid_api_key"},
		{local(401, `{"error":"Missing API key"}`), "client.invalid_api_key"},
		{Input{Status: 502, UpstreamSent: false, Body: `dial tcp 10.0.0.1:443: connect: connection refused`}, "cpa.network"},
	}
	for _, test := range tests {
		if got := Classify(test.in); got != test.want {
			t.Errorf("Classify(%d, %s) = %s, want %s", test.in.Status, test.in.Body, got, test.want)
		}
	}
}
