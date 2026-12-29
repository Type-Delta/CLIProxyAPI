// Package failureclass assigns stable root-cause classes to failed proxy requests.
package failureclass

import (
	"fmt"
	"net/http"
	"slices"
	"strings"

	mojson "github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
)

// Input contains the evidence available when a request fails.
type Input struct {
	Status, UpstreamStatus               int
	Body, Code, ExecutorType, FailureHop string
	UpstreamSent, Canceled               bool
}

var validClasses = []string{
	"client.invalid_api_key", "client.invalid_request", "client.unsupported_parameter", "client.context_length", "client.payload_too_large", "client.model_not_found", "client.content_policy", "client.not_found", "client.safeguard_rejected", "client.policy_denied", "client.key_limit_reached",
	"cpa.safeguard_failed", "cpa.credential_unavailable", "cpa.network", "cpa.upstream_request_invalid", "cpa.interrupted", "cpa.internal",
	"provider.overloaded", "provider.quota_exhausted", "provider.rate_limited", "provider.auth_rejected", "provider.service_denied", "provider.unavailable", "provider.timeout", "provider.connection", "provider.model_unavailable", "provider.other",
	"cached.quota_exhausted", "cached.overloaded", "cached.rate_limited", "cached.auth_rejected", "cached.service_denied", "cached.unavailable", "cached.timeout", "cached.model_unavailable", "cached.credential_unavailable", "cached.other",
}

const maxScanBytes = 16 * 1024

type errorFields struct {
	code, typ, message, reason, status string
}

// Classify returns a stable root-cause class. Empty means success or cancellation.
func Classify(in Input) string {
	class := classify(in, 0)
	// A request that CPA answered itself never reached a provider, whatever its
	// message quotes.
	if strings.HasPrefix(class, "provider.") && !in.UpstreamSent && in.UpstreamStatus == 0 && strings.EqualFold(strings.TrimSpace(in.FailureHop), "client_to_cpa") {
		if in.Status >= http.StatusInternalServerError {
			return "cpa.internal"
		}
		return "client.invalid_request"
	}
	return class
}

func classify(in Input, depth int) string {
	if in.Canceled {
		return ""
	}
	body := boundedText(in.Body)
	code := strings.ToLower(strings.TrimSpace(in.Code))
	fields := parseErrorFields(body)
	if fields.code != "" {
		code = fields.code
	}
	typ := fields.typ
	message := strings.ToLower(strings.TrimSpace(fields.message))
	reason := strings.ToLower(strings.TrimSpace(fields.reason))
	text := strings.ToLower(strings.TrimSpace(body))
	providerHop := strings.EqualFold(strings.TrimSpace(in.FailureHop), "provider_to_cpa")
	noUpstream := !in.UpstreamSent && in.UpstreamStatus == 0 && !providerHop
	upstream := in.UpstreamSent || in.UpstreamStatus != 0 || providerHop

	if depth == 0 && isCooldownCode(code, text) {
		last := lastUpstreamError(body)
		if last == "" {
			return "cached.other"
		}
		lastLower := strings.ToLower(last)
		if strings.Contains(lastLower, "credential is disabled") {
			return "cpa.credential_unavailable"
		}
		if hasExactCredentialUnavailable(lastLower) {
			return "cached.credential_unavailable"
		}
		original := classify(Input{Body: summaryEnvelope(last), UpstreamSent: true, UpstreamStatus: in.UpstreamStatus}, depth+1)
		if cached := "cached." + strings.TrimPrefix(original, "provider."); slices.Contains(validClasses, cached) {
			return cached
		}
		return "cached.other"
	}

	// CPA errors are identified by CPA's own codes or exact messages. Generic
	// words such as "internal error" are deliberately excluded here.
	if noUpstream && (isCredentialCode(code) || hasExactCredentialUnavailable(text) || strings.EqualFold(strings.TrimSpace(in.ExecutorType), "auth-selection")) {
		return "cpa.credential_unavailable"
	}
	if isKeyLimit(code, message, text) && noUpstream {
		return "client.key_limit_reached"
	}
	if isSafeguard(code, message, text) {
		if isSafeguardFailure(code, text) {
			return "cpa.safeguard_failed"
		}
		return "client.safeguard_rejected"
	}
	if isUpstreamRequestInvalid(code, typ, reason, text) {
		return "cpa.upstream_request_invalid"
	}
	// Once the provider answered, these phrases describe the provider's own calls.
	answered := in.UpstreamStatus >= http.StatusBadRequest
	cpaToClient := strings.EqualFold(strings.TrimSpace(in.FailureHop), "cpa_to_client")
	if !answered && (strings.Contains(text, "context canceled") || (cpaToClient && strings.Contains(text, "http2: response body closed"))) {
		return "cpa.interrupted"
	}
	if !answered && isNetwork(text) {
		return "cpa.network"
	}

	// A 5xx is the provider's failure unless its error code says otherwise, so
	// client wording in the message does not count.
	if in.UpstreamStatus >= http.StatusInternalServerError {
		switch {
		case isPolicy(code, typ, "", ""):
			return "client.content_policy"
		case isContextLength(code, "", ""):
			return "client.context_length"
		case isQuota(code, typ, reason, message, text):
			return "provider.quota_exhausted"
		case in.UpstreamStatus == 529 || isOverloaded(code, typ, reason, message, text):
			return "provider.overloaded"
		case isConnection(text):
			return "provider.connection"
		case isTimeout(text, in):
			return "provider.timeout"
		}
		return "provider.unavailable"
	}

	// Structured client errors take precedence over status fallbacks.
	if isPolicy(code, typ, message, text) {
		return "client.content_policy"
	}
	if isContextLength(code, message, text) {
		return "client.context_length"
	}
	// Providers reuse client error types such as invalid_request_error for
	// billing, account and capacity failures, so those are settled first.
	if upstream {
		status := in.UpstreamStatus
		if status == 0 {
			status = in.Status
		}
		switch {
		case status == http.StatusPaymentRequired || isQuota(code, typ, reason, message, text):
			return "provider.quota_exhausted"
		case isServiceDenied(code, typ, message, text):
			return "provider.service_denied"
		case status == http.StatusUnauthorized || status == http.StatusForbidden:
			return "provider.auth_rejected"
		case status >= http.StatusInternalServerError && isOverloaded(code, typ, reason, message, text):
			return "provider.overloaded"
		}
	}
	if isModelNotFound(code, typ, message, text) {
		if upstream || (text == "not_found" && (in.Status == http.StatusNotFound || in.UpstreamStatus == http.StatusNotFound)) {
			return "provider.model_unavailable"
		}
		return "client.model_not_found"
	}
	if isUnsupported(code, message, text) {
		return "client.unsupported_parameter"
	}
	if in.Status == http.StatusRequestEntityTooLarge || in.UpstreamStatus == http.StatusRequestEntityTooLarge || strings.Contains(text, "decoded body exceeds") {
		return "client.payload_too_large"
	}
	if isInvalidAPIKey(code, message, text) {
		if upstream {
			return "provider.auth_rejected"
		}
		return "client.invalid_api_key"
	}
	if isClientPolicyDenied(text, upstream) {
		return "client.policy_denied"
	}
	if isClientNotFound(text) {
		return "client.not_found"
	}
	if code == "invalid_request_error" || typ == "invalid_request_error" || strings.Contains(text, "invalid_request_error") || strings.Contains(text, "invalid request") && (in.Status == http.StatusBadRequest || in.Status == http.StatusUnprocessableEntity || in.UpstreamStatus == http.StatusBadRequest || in.UpstreamStatus == http.StatusUnprocessableEntity) || strings.Contains(reason, "request_body_invalid") || strings.Contains(text, "too many inline media segments") || strings.Contains(text, "incorrect role information") || strings.Contains(text, "message content does not match any supported variant") || strings.Contains(text, "failed to deserialize the json body") || fields.status == "invalid_argument" || strings.Contains(typ, "badrequest") || (in.UpstreamStatus == http.StatusUnprocessableEntity && !isUnavailable(code, typ, message, text, in)) {
		return "client.invalid_request"
	}

	// Provider response bodies are checked before their HTTP status. This keeps
	// quota, route limits, and capacity failures distinct when all use 429.
	if isQuota(code, typ, reason, message, text) {
		return "provider.quota_exhausted"
	}
	if isServiceDenied(code, typ, message, text) {
		return "provider.service_denied"
	}
	if isAuthRejected(code, typ, message, text, in) {
		return "provider.auth_rejected"
	}
	if isRateLimited(code, typ, message, text) {
		return "provider.rate_limited"
	}
	if isOverloaded(code, typ, reason, message, text) {
		return "provider.overloaded"
	}
	if !upstream && (code == "internal_server_error" || code == "internal_error" || text == "internal error" || message == "internal error") {
		return "cpa.internal"
	}
	if isConnection(text) {
		return "provider.connection"
	}
	if isTimeout(text, in) {
		return "provider.timeout"
	}
	if isUnavailable(code, typ, message, text, in) {
		return "provider.unavailable"
	}
	if in.Status == http.StatusTooManyRequests || in.Status == 529 || in.UpstreamStatus == http.StatusTooManyRequests || in.UpstreamStatus == 529 {
		return "provider.overloaded"
	}

	if in.Status == http.StatusBadRequest && !upstream {
		return "client.invalid_request"
	}
	if (in.Status == http.StatusUnauthorized || in.Status == http.StatusForbidden) && !upstream {
		return "client.invalid_api_key"
	}
	if in.Status == http.StatusRequestTimeout || in.Status == http.StatusGatewayTimeout || in.UpstreamStatus == http.StatusRequestTimeout || in.UpstreamStatus == http.StatusGatewayTimeout {
		return "provider.timeout"
	}
	if in.Status >= 500 && in.Status <= 599 {
		return "provider.unavailable"
	}
	if in.Status >= 400 || in.UpstreamStatus >= 400 {
		return "provider.other"
	}
	return "provider.other"
}

func boundedText(value string) string {
	value = strings.TrimSpace(value)
	if len(value) > maxScanBytes {
		value = value[:maxScanBytes]
	}
	return value
}

func isCredentialCode(code string) bool {
	switch code {
	case "auth_unavailable", "session_auth_unavailable", "session_absolute_auth_unavailable":
		return true
	default:
		return false
	}
}

func hasExactCredentialUnavailable(text string) bool {
	return strings.Contains(text, "auth_not_found") || strings.Contains(text, "no auth available") || strings.Contains(text, "affinity unavailable")
}

func isCooldownCode(code, text string) bool {
	return code == "model_cooldown" || code == "session_absolute_auth_unavailable" || strings.Contains(text, "model_cooldown") || (strings.Contains(text, "last_upstream_error") || strings.Contains(text, "last upstream error: ")) && strings.Contains(text, "auth_unavailable")
}

// summaryEnvelope restores the error envelope that CPA flattened to
// "code: message" when it stored the last upstream error.
func summaryEnvelope(last string) string {
	code, message, found := strings.Cut(last, ": ")
	if !found || code == "" || strings.ContainsAny(code, " \t\r\n{}[]<>\"") {
		return last
	}
	envelope, err := mojson.Marshal(map[string]any{"error": map[string]string{"code": code, "type": code, "message": message}})
	if err != nil {
		return last
	}
	return string(envelope)
}

func isKeyLimit(code, message, text string) bool {
	return code == "usage_limit_exceeded" || strings.HasPrefix(message, "usage limit exceeded:") || strings.Contains(text, "usage limit exceeded: requests limit of") || strings.Contains(text, "usage limit exceeded: tokens limit of")
}

func isSafeguard(code, message, text string) bool {
	switch code {
	case "oauth_safeguard", "antigravity_oauth_safeguard_rejected", "antigravity_reference_unavailable":
		return true
	}
	for _, value := range []string{message, text} {
		if strings.HasPrefix(value, "claude oauth safeguard") || strings.HasPrefix(value, "antigravity oauth safeguard") {
			return true
		}
	}
	return false
}

// isSafeguardFailure separates refusals the client cannot fix, such as a
// missing reference capture or a wrong destination or token chosen by CPA, from
// refusals of the client's request format.
func isSafeguardFailure(code, text string) bool {
	if code == "antigravity_reference_unavailable" {
		return true
	}
	for _, marker := range []string{"requires a current claude code capture", "invalid private claude code reference", "no valid private reference", "upstream destination", "oauth bearer", "the outbound path must match", "the outbound content-type or user-agent", "must match the selected credential"} {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

func isUpstreamRequestInvalid(code, typ, reason, text string) bool {
	return code == "missingsessionid" || typ == "missingsessionid" || reason == "missingsessionid" || strings.Contains(text, "missingsessionid") || strings.Contains(text, "invalid gemini function call history")
}

func isPolicy(code, typ, message, text string) bool {
	switch code {
	case "cyber_policy", "cyber_policy_violation", "bio_policy", "misalignment_policy_violation", "content_policy_violation", "image_content_policy_violation":
		return true
	}
	if typ == "content_policy_error" || typ == "policy_violation" {
		return true
	}
	if message == "request blocked." || message == "request blocked" {
		return true
	}
	return strings.HasPrefix(text, "claude refusal") || text == "safety system refusal" || strings.Contains(text, "misalignment_policy_violation") || strings.Contains(text, "blocked by our safety systems") || strings.Contains(text, "cybersecurity risk")
}

func isContextLength(code, message, text string) bool {
	return code == "context_length_exceeded" || code == "context_too_large" || strings.Contains(message, "maximum context length") || strings.Contains(message, "prompt is too long") || strings.Contains(text, "maximum context length") || strings.Contains(text, "exceeds the context window") || strings.Contains(text, "input token count") && strings.Contains(text, "exceeds the maximum")
}

func isUnsupported(code, message, text string) bool {
	return code == "unsupported_value" || code == "unsupported_parameter" || strings.HasPrefix(message, "unsupported parameter") || strings.Contains(message, "not supported") || strings.Contains(message, "does not support") || strings.Contains(text, "does not support") || strings.Contains(text, "only text and image_url are supported") || strings.Contains(text, "level \"minimal\" not supported") || strings.Contains(text, "hosted tool") && strings.Contains(text, "not supported") || strings.Contains(text, "include_server_side_tool_invocations")
}

func isClientPolicyDenied(text string, upstream bool) bool {
	return !upstream && (strings.Contains(text, "for benchmark tasks") || strings.Contains(text, "benchmark tasks cannot use"))
}

func isInvalidAPIKey(code, message, text string) bool {
	return code == "invalid_api_key" || strings.Contains(message, "invalid api key") || strings.Contains(message, "api key not valid") || strings.Contains(text, "invalid_api_key")
}

func isModelNotFound(code, typ, message, text string) bool {
	return code == "model_not_found" || typ == "model_not_found" || typ == "not_found_error" || strings.Contains(message, "invalid model id") || strings.Contains(text, "unknown provider for model") || text == "not_found" || strings.Contains(text, "requested entity was not found") || strings.Contains(text, "not_found_error")
}

func isClientNotFound(text string) bool {
	return strings.Contains(text, "item with id") && strings.Contains(text, "not found") && strings.Contains(text, "store")
}

func isQuota(code, typ, reason, message, text string) bool {
	if code == "usage_limit_reached" || typ == "usage_limit_reached" || code == "subscription_sharing_usage_limit_exceeded" || code == "insufficient_balance" || code == "insufficient_quota" || code == "quota_exceeded" || code == "quota-exceeded" || code == "credential_quota" || code == "billing_hard_limit_reached" || strings.Contains(message, "credit balance is too low") || strings.EqualFold(reason, "monthly_request_count") {
		return true
	}
	if text == "quota" || text == "quota exhausted" || text == "credential_quota" || strings.HasPrefix(text, "you have reached the limit") {
		return true
	}
	return strings.Contains(message, "individual quota reached") || strings.Contains(message, "usage limit has been reached") || strings.Contains(message, "usage limit reached") || strings.Contains(message, "would exceed your account's rate limit") || strings.Contains(text, "would exceed your account's rate limit") || strings.Contains(text, "credits_required") || strings.Contains(text, "usage credits are required") || strings.Contains(text, "insufficient_balance") || strings.Contains(text, "individual quota reached") || strings.Contains(text, "usage limit has been reached") || strings.Contains(text, "usage limit reached") || strings.Contains(text, "usage_limit_reached") || strings.Contains(text, "gousagelimiterror")
}

func isServiceDenied(code, typ, message, text string) bool {
	if code == "oauth_not_allowed" || code == "oauth_not_allowed_for_organization" || code == "unsupported_country_region_territory" {
		return true
	}
	for _, marker := range []string{
		"oauth_not_allowed_for_organization",
		"authentication is currently not allowed",
		"organization has been disabled",
		"hosted outside europe and the united states",
		"country, region, or territory not supported",
		"model access is disabled",
		"service has been disabled in this account",
		"violation of terms of service",
		"verify your account to continue",
		"subscription is required",
		"account_on_hold",
	} {
		if strings.Contains(message, marker) || strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

func isAuthRejected(code, typ, message, text string, in Input) bool {
	if code == "authentication_error" || code == "permission_error" || typ == "authentication_error" || strings.Contains(message, "oauth access token has been revoked") || strings.Contains(message, "bearer token included in the request is invalid") || strings.Contains(text, "oauth access token has been revoked") {
		return true
	}
	return (in.UpstreamStatus == http.StatusUnauthorized || in.UpstreamStatus == http.StatusForbidden || in.Status == http.StatusUnauthorized || in.Status == http.StatusForbidden) && (in.UpstreamSent || in.UpstreamStatus != 0) && !strings.Contains(text, "oauth safeguard")
}

func isRateLimited(code, typ, message, text string) bool {
	if code == "tier_limit_exceeded" || strings.Contains(message, "concurrency limit exceeded") {
		return true
	}
	if code == "route_rate_limit_exceeded" || code == "rate_limit_exceeded" || typ == "rate_limit_error" || strings.Contains(text, "route_rate_limit_exceeded") || strings.Contains(message, "rate limit exceeded") || strings.Contains(message, "rate limit reached") {
		return !strings.Contains(message, "servers are currently overloaded") && !strings.Contains(message, "inference service is overloaded") && !strings.Contains(message, "usage limit") && !strings.Contains(message, "at capacity")
	}
	return false
}

func isOverloaded(code, typ, reason, message, text string) bool {
	if code == "server_is_overloaded" || code == "overloaded_error" || typ == "overloaded_error" || code == "upstream_rate_limited" || strings.Contains(text, "upstream_rate_limited") || typ == "service_unavailable_error" && strings.Contains(message, "overload") || strings.EqualFold(reason, "model_temporarily_unavailable") {
		return true
	}
	for _, marker := range []string{"inference service is overloaded", "servers are currently overloaded", "stream disconnected", "stream closed before [done]", "incomplete sse data frame", "internal_error; received from peer", "stream internal_error", "upstream stream ended with incomplete sse data frame", "upstream stream closed before", "temporarily overloaded", "engine is currently overloaded", "unexpectedly high load", "no capacity available", "at capacity"} {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

func isConnection(text string) bool {
	return strings.Contains(text, "connection reset by peer") || strings.Contains(text, "protocol_error") || strings.Contains(text, "protocol error") || strings.Contains(text, "http2: response body closed") || strings.Contains(text, "goaway and closed the connection") || strings.Contains(text, "unexpected eof") || strings.HasSuffix(text, ": eof") || text == "eof" || strings.Contains(text, "use of closed network connection") || strings.Contains(text, "broken pipe")
}

func isNetwork(text string) bool {
	return strings.Contains(text, "dial tcp") || strings.Contains(text, "lookup ") && (strings.Contains(text, "no such host") || strings.Contains(text, "server misbehaving")) || strings.Contains(text, "network is unreachable")
}

func isTimeout(text string, in Input) bool {
	if !strings.Contains(text, "dial tcp") && (strings.Contains(text, "i/o timeout") || strings.Contains(text, "deadline exceeded") || strings.Contains(text, "timed out") || strings.Contains(text, "tls handshake timeout") || strings.Contains(text, "a timeout occurred")) {
		return true
	}
	return in.Status == http.StatusRequestTimeout || in.Status == http.StatusGatewayTimeout || in.Status == 524 || in.UpstreamStatus == http.StatusRequestTimeout || in.UpstreamStatus == http.StatusGatewayTimeout || in.UpstreamStatus == 524
}

func isUnavailable(code, typ, message, text string, in Input) bool {
	if code == "upstream_error" || strings.Contains(code, "upstream_unavailable") || strings.Contains(message, "upstream model service failed") || strings.Contains(text, "upstream model service failed") || strings.Contains(text, "upstream stream returned an error payload") || strings.Contains(text, "antigravity_target_unavailable") || strings.Contains(text, "dns resolution error") && strings.Contains(text, "cloudflare") {
		return true
	}
	if in.UpstreamStatus >= 500 && in.UpstreamStatus <= 599 || in.Status >= 500 && in.Status <= 599 && (in.UpstreamSent || in.UpstreamStatus != 0) {
		return true
	}
	if typ == "server_error" || code == "server_error" || code == "internal_server_error" {
		return in.UpstreamStatus >= 500 || in.Status >= 500 || strings.Contains(message, "error occurred while processing") || strings.Contains(message, "endpoint is unavailable")
	}
	return false
}

// parseErrorFields reads the common error envelope without treating arbitrary
// prose as a machine-readable error code.
func parseErrorFields(body string) errorFields {
	for _, raw := range jsonCandidates(body) {
		for _, prefix := range []string{"error.", "response.error.", "response.failed.error.", ""} {
			fields := errorFields{
				code:    strings.ToLower(strings.TrimSpace(ojson.GetBytesNoCopy(raw, prefix+"code").String())),
				typ:     strings.ToLower(strings.TrimSpace(ojson.GetBytesNoCopy(raw, prefix+"type").String())),
				message: ojson.GetBytesNoCopy(raw, prefix+"message").String(),
				reason:  strings.ToLower(strings.TrimSpace(ojson.GetBytesNoCopy(raw, prefix+"reason").String())),
				status:  strings.ToLower(strings.TrimSpace(ojson.GetBytesNoCopy(raw, prefix+"status").String())),
			}
			if fields.code != "" || fields.message != "" || fields.reason != "" || fields.typ != "" && fields.typ != "error" {
				return fields
			}
		}
		// Some services send the message as a bare string.
		for _, path := range []string{"error", "detail"} {
			if value := ojson.GetBytesNoCopy(raw, path); value.Type == ojson.String && value.String() != "" {
				return errorFields{message: strings.Clone(value.String())}
			}
		}
	}
	return errorFields{}
}

func jsonCandidates(body string) [][]byte {
	body = boundedText(body)
	var candidates [][]byte
	for i := 0; i < len(body); i++ {
		if body[i] != '{' && body[i] != '[' {
			continue
		}
		end := balancedJSONEnd(body, i)
		if end > i && ojson.ValidBytes([]byte(body[i:end])) {
			candidates = append(candidates, []byte(body[i:end]))
			i = end - 1
		}
	}
	return candidates
}

func balancedJSONEnd(body string, start int) int {
	stack := make([]byte, 0, 8)
	inString, escaped := false, false
	for i := start; i < len(body); i++ {
		char := body[i]
		if inString {
			if escaped {
				escaped = false
			} else if char == '\\' {
				escaped = true
			} else if char == '"' {
				inString = false
			}
			continue
		}
		switch char {
		case '"':
			inString = true
		case '{', '[':
			stack = append(stack, char)
		case '}', ']':
			if len(stack) == 0 || char == '}' && stack[len(stack)-1] != '{' || char == ']' && stack[len(stack)-1] != '[' {
				return 0
			}
			stack = stack[:len(stack)-1]
			if len(stack) == 0 {
				return i + 1
			}
		}
	}
	return 0
}

// lastUpstreamError extracts one complete JSON or quoted value. It does not
// recursively walk arbitrary nested errors, which bounds work on hostile input.
func lastUpstreamError(body string) string {
	value := boundedText(body)
	lower := strings.ToLower(value)
	key := "last_upstream_error"
	pos := strings.Index(lower, key)
	if pos < 0 {
		// auth_unavailable carries the summary as "(...; last upstream error: X)".
		textKey := "last upstream error: "
		if pos = strings.Index(lower, textKey); pos < 0 {
			return ""
		}
		value, _, _ = strings.Cut(value[pos+len(textKey):], "); check ")
		return strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(value), ")"))
	}
	pos += len(key)
	for pos < len(value) {
		if value[pos] == ' ' || value[pos] == '\t' || value[pos] == '\r' || value[pos] == '\n' || value[pos] == ':' || value[pos] == '=' {
			pos++
			continue
		}
		if value[pos] == '"' && pos+1 < len(value) {
			next := pos + 1
			for next < len(value) && (value[next] == ' ' || value[next] == '\t' || value[next] == '\r' || value[next] == '\n') {
				next++
			}
			if next < len(value) && (value[next] == ':' || value[next] == '=') {
				pos++
				continue
			}
		}
		break
	}
	if pos >= len(value) {
		return ""
	}
	if value[pos] == '"' {
		end := quotedEnd(value, pos)
		if end == 0 {
			return ""
		}
		var decoded string
		if err := mojson.Unmarshal([]byte(value[pos:end]), &decoded); err == nil {
			return strings.TrimSpace(decoded)
		}
		return strings.TrimSpace(value[pos+1 : end-1])
	}
	if value[pos] == '{' || value[pos] == '[' {
		end := balancedJSONEnd(value, pos)
		if end > pos {
			return strings.TrimSpace(value[pos:end])
		}
	}
	end := pos
	for end < len(value) && value[end] != ',' && value[end] != '}' && value[end] != '\n' {
		end++
	}
	return strings.Trim(strings.TrimSpace(value[pos:end]), "\"'")
}

func quotedEnd(value string, start int) int {
	escaped := false
	for i := start + 1; i < len(value); i++ {
		if escaped {
			escaped = false
			continue
		}
		if value[i] == '\\' {
			escaped = true
		} else if value[i] == '"' {
			return i + 1
		}
	}
	return 0
}

// Category returns the root category, accepting legacy values.
func Category(class string) string {
	class = Normalize(class)
	if i := strings.IndexByte(class, '.'); i > 0 {
		return class[:i]
	}
	return ""
}

// CountsAgainstHealth reports whether a failure belongs in health denominators.
func CountsAgainstHealth(class string) bool {
	category := Category(class)
	return category == "cpa" || category == "provider"
}

// Normalize maps legacy persisted values to the current taxonomy.
func Normalize(class string) string {
	switch strings.TrimSpace(class) {
	case "rate_limited":
		return "provider.overloaded"
	case "upstream_unavailable":
		return "provider.unavailable"
	case "upstream_rejected":
		return "provider.other"
	case "transport_failure":
		return "cpa.network"
	case "auth_unavailable":
		return "cached.other"
	default:
		return strings.TrimSpace(class)
	}
}

// SQL returns a ClickHouse expression that normalizes a stored class.
func SQL(column string) string {
	if strings.TrimSpace(column) == "" {
		column = "error_class"
	}
	return fmt.Sprintf("multiIf(%[1]s = 'rate_limited', 'provider.overloaded', %[1]s = 'upstream_unavailable', 'provider.unavailable', %[1]s = 'upstream_rejected', 'provider.other', %[1]s = 'transport_failure', 'cpa.network', %[1]s = 'auth_unavailable', 'cached.other', %[1]s)", column)
}

// HealthFailureSQL returns a ClickHouse boolean expression for health failures.
func HealthFailureSQL(column string) string {
	return fmt.Sprintf("(startsWith(%s, 'cpa.') OR startsWith(%s, 'provider.'))", SQL(column), SQL(column))
}

// All returns every current class in stable order.
func All() []string { return append([]string(nil), validClasses...) }
