package failureclass

import "testing"

// These cases are redacted representatives of every distinct diagnostic shape
// observed in the 45-day production export. They contain no request data or IDs.
func TestClassifyRedactedProductionShapes(t *testing.T) {
	tests := []struct {
		name string
		in   Input
		want string
	}{
		{"auth selection", Input{ExecutorType: "auth-selection"}, "cpa.credential_unavailable"},
		{"Kiro invalid model", Input{UpstreamStatus: 400, UpstreamSent: true, Body: `kiro upstream returned 400: {"message":"Invalid model ID. Please select a different model to continue.","reason":"INVALID_MODEL_ID"}`}, "provider.model_unavailable"},
		{"Kiro monthly count", Input{UpstreamStatus: 402, UpstreamSent: true, Body: `{"message":"You have reached the limit.","reason":"MONTHLY_REQUEST_COUNT"}`}, "provider.quota_exhausted"},
		{"inline media count", Input{UpstreamStatus: 400, UpstreamSent: true, Body: `kiro upstream returned 400: {"message":"too many inline media segments: 103 exceeds limit 100","reason":"IMAGE_COUNT_EXCEEDED"}`}, "client.invalid_request"},
		{"context canceled", Input{UpstreamStatus: 200, UpstreamSent: true, Body: "context canceled"}, "cpa.interrupted"},
		{"Claude account rate", Input{UpstreamStatus: 429, UpstreamSent: true, Body: `{"type":"error","error":{"type":"rate_limit_error","message":"This request would exceed your account's rate limit."}}`}, "provider.rate_limited"},
		{"Codex peer reset", Input{UpstreamStatus: 200, UpstreamSent: true, Body: "stream error: stream ID 1; INTERNAL_ERROR; received from peer"}, "provider.overloaded"},
		{"policy code", Input{UpstreamStatus: 200, UpstreamSent: true, Body: `{"error":{"type":"invalid_request_error","code":"misalignment_policy_violation","message":"blocked by safety systems"}}`}, "client.content_policy"},
		{"Kiro request body invalid", Input{UpstreamStatus: 400, UpstreamSent: true, Body: `kiro upstream returned 400: {"message":"Invalid tool use format.","reason":"REQUEST_BODY_INVALID"}`}, "client.invalid_request"},
		{"Kiro high load", Input{UpstreamStatus: 500, UpstreamSent: true, Body: `{"message":"Encountered unexpectedly high load when processing the request, please try again.","reason":"MODEL_TEMPORARILY_UNAVAILABLE"}`}, "provider.overloaded"},
		{"Kiro service unavailable stream", Input{UpstreamStatus: 200, UpstreamSent: true, Body: `Kiro stream exception serviceUnavailableError: {"message":"The service is temporarily unavailable.","reason":"MODEL_TEMPORARILY_UNAVAILABLE"}`}, "provider.overloaded"},
		{"Claude safeguard", Input{Body: "Claude OAuth safeguard expects the Claude Code beta or a supported native helper request."}, "client.safeguard_rejected"},
		{"reset after dial", Input{UpstreamStatus: 200, UpstreamSent: true, Body: "read tcp 10.0.0.1:443: read: connection reset by peer"}, "provider.connection"},
		{"incomplete SSE", Input{UpstreamStatus: 200, UpstreamSent: true, Body: "upstream stream ended with incomplete SSE data frame"}, "provider.overloaded"},
		{"revoked token", Input{UpstreamStatus: 401, UpstreamSent: true, Body: `{"type":"error","error":{"type":"authentication_error","message":"OAuth access token has been revoked."}}`}, "provider.auth_rejected"},
		{"Go usage limit", Input{UpstreamStatus: 429, UpstreamSent: true, Body: `{"type":"error","error":{"type":"GoUsageLimitError","message":"OpenCode Go usage limit reached"}}`}, "provider.quota_exhausted"},
		{"Codex usage limit", Input{UpstreamStatus: 429, UpstreamSent: true, Body: `{"error":{"type":"usage_limit_reached","message":"The usage limit has been reached"}}`}, "provider.quota_exhausted"},
		{"gateway HTML", Input{UpstreamStatus: 504, UpstreamSent: true, Body: "<html><body>gateway timeout</body></html>"}, "provider.timeout"},
		{"upstream 503", Input{UpstreamStatus: 503, UpstreamSent: true, Body: "status 503"}, "provider.unavailable"},
		{"hosted tool unsupported", Input{Body: `hosted tool "web_search" is not supported by Chat Completions; use Responses`, FailureHop: "cpa_to_provider"}, "client.unsupported_parameter"},
		{"context window", Input{UpstreamStatus: 400, UpstreamSent: true, Body: `{"error":{"type":"invalid_request_error","message":"Your input exceeds the context window of this model."}}`}, "client.context_length"},
		{"credits required", Input{UpstreamStatus: 429, UpstreamSent: true, Body: `{"type":"error","error":{"type":"rate_limit_error","message":"Usage credits are required for this model.","details":{"error_code":"credits_required"}}}`}, "provider.rate_limited"},
		{"server overload", Input{UpstreamStatus: 200, UpstreamSent: true, Body: `{"error":{"type":"service_unavailable_error","code":"server_is_overloaded","message":"Our servers are currently overloaded."}}`}, "provider.overloaded"},
		{"provider malformed role", Input{UpstreamStatus: 400, UpstreamSent: true, Body: `{"error":{"code":"1214","message":"Incorrect role information"}}`}, "client.invalid_request"},
		{"cyber refusal", Input{UpstreamStatus: 200, UpstreamSent: true, Body: "claude refusal (cyber): Cyber safeguards flagged this message."}, "client.content_policy"},
		{"missing session", Input{UpstreamStatus: 400, UpstreamSent: true, Body: `{"type":"error","error":{"type":"MissingSessionID","message":"Request is missing x-opencode-session"}}`}, "cpa.upstream_request_invalid"},
		{"bearer invalid", Input{UpstreamStatus: 403, UpstreamSent: true, Body: `kiro upstream returned 403: {"message":"The bearer token included in the request is invalid."}`}, "provider.auth_rejected"},
		{"route limit", Input{UpstreamStatus: 429, UpstreamSent: true, Body: `{"error":{"code":"route_rate_limit_exceeded","message":"Rate limit exceeded"}}`}, "provider.rate_limited"},
		{"bad gateway", Input{UpstreamStatus: 502, UpstreamSent: true, Body: "Bad Gateway"}, "provider.unavailable"},
		{"max output invalid", Input{UpstreamStatus: 400, UpstreamSent: true, Body: `{"error":{"type":"server_error","code":"invalid_request_error","message":"max_output_tokens must be >= 16"}}`}, "client.invalid_request"},
		{"Claude prompt too long", Input{UpstreamStatus: 400, UpstreamSent: true, Body: `{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 1272703 tokens > maximum"}}`}, "client.context_length"},
		{"GOAWAY", Input{UpstreamStatus: 200, UpstreamSent: true, Body: "http2: server sent GOAWAY and closed the connection"}, "provider.connection"},
		{"subscription permission", Input{UpstreamStatus: 403, UpstreamSent: true, Body: `{"error":{"type":"permission_error","message":"An active subscription is required"}}`}, "provider.auth_rejected"},
		{"Gemini not found", Input{UpstreamStatus: 404, UpstreamSent: true, Body: `{"error":{"code":404,"message":"Requested entity was not found.","status":"NOT_FOUND"}}`}, "provider.model_unavailable"},
		{"Claude not found", Input{UpstreamStatus: 404, UpstreamSent: true, Body: `{"type":"error","error":{"type":"not_found_error","message":"model: claude-sonnet"}}`}, "provider.model_unavailable"},
		{"DNS lookup", Input{Body: "dial tcp: lookup provider.invalid on 127.0.0.11:53: server misbehaving"}, "cpa.network"},
		{"provider stream payload error", Input{UpstreamStatus: 200, UpstreamSent: true, Body: "upstream stream returned an error payload"}, "provider.unavailable"},
		{"invalid function history", Input{Body: "antigravity executor: invalid Gemini function call history: request.contents[62]"}, "cpa.upstream_request_invalid"},
		{"unknown deserialize error", Input{UpstreamStatus: 400, UpstreamSent: true, Body: `{"error":{"type":"server_error","message":"Upstream request failed: Failed to deserialize the JSON body"}}`}, "provider.other"},
		{"gateway conflict HTML", Input{UpstreamStatus: 409, UpstreamSent: true, Body: "<!doctype html><html>gateway conflict</html>"}, "provider.other"},
		{"tier concurrency limit", Input{UpstreamStatus: 400, UpstreamSent: true, Body: `{"error":{"code":"tier_limit_exceeded","message":"Plan concurrency limit exceeded"}}`}, "provider.other"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(tc.in); got != tc.want {
				t.Fatalf("Classify() = %q, want %q", got, tc.want)
			}
		})
	}
}
