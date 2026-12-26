package model

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/failureclass"
)

// LegacyCanceledAttempt accepts only attempt-level cancellation evidence. A final
// proxy error belongs to the request and may follow genuine failed retry attempts.
func LegacyCanceledAttempt(body string) bool {
	body = strings.TrimSpace(body)
	return body == "context canceled" || ((strings.HasPrefix(body, "Post \"") || strings.HasPrefix(body, "Get \"")) && strings.HasSuffix(body, "\": context canceled"))
}

func ProviderFailureBody(body string) bool {
	body = strings.ToLower(body)
	for _, marker := range []string{"server_is_overloaded", "\"code\":\"server_error\"", "\"type\":\"server_error\"", "kiro stream exception", "upstream stream returned an error payload", "stream disconnected before completion", "upstream stream closed before", "unexpected eof", "internal_error; received from peer"} {
		if strings.Contains(body, marker) {
			return true
		}
	}
	return false
}

// ClassifyEvent supplies historical metadata without rewriting stored rows or
// aggregates. Explicit outcomes always win over request-level diagnostics.
func ClassifyEvent(e *Event) {
	if e == nil {
		return
	}
	legacy := e.Outcome == ""
	body := ""
	if e.UpstreamErrorBody != nil {
		body = *e.UpstreamErrorBody
	}
	if strings.TrimSpace(body) == "" && e.ProxyError != nil {
		body = *e.ProxyError
	}
	if legacy {
		e.Outcome = "failed"
		if e.Succeeded {
			e.Outcome = "succeeded"
		} else if LegacyCanceledAttempt(body) {
			e.Outcome = "canceled"
			source := "unknown"
			e.CancellationSource = &source
		}
	}
	e.Succeeded = e.Outcome != "failed"
	if e.Outcome != "failed" {
		e.FailureHop = nil
		e.ErrorClass = nil
		return
	}

	status := 0
	if e.ProxyStatusCode != nil {
		status = *e.ProxyStatusCode
	}
	upstreamStatus := 0
	if e.UpstreamStatusCode != nil {
		upstreamStatus = *e.UpstreamStatusCode
	}
	code := valueOrEmpty(e.ErrorClass)
	class := ""
	if strings.Contains(code, ".") || strings.TrimSpace(body) == "" && code != "" {
		// A current class was assigned with evidence that is not stored here.
		class = failureclass.Normalize(code)
	} else {
		class = failureclass.Classify(failureclass.Input{
			Status: status, UpstreamStatus: upstreamStatus, Body: body, Code: code,
			ExecutorType: e.ExecutorType, FailureHop: valueOrEmpty(e.FailureHop),
			UpstreamSent: e.UpstreamSentAt != nil, Canceled: e.Outcome == "canceled",
		})
	}
	if class != "" {
		e.ErrorClass = &class
	}

	// A supplied hop is authoritative. Older rows need a conservative inference
	// from the recorded provider leg and the final response body.
	if e.FailureHop != nil {
		if e.UpstreamSentAt == nil && refusedBeforeProvider(class) {
			e.UpstreamStatusCode = nil
		}
		return
	}
	hop := ""
	if e.UpstreamSentAt == nil && refusedBeforeProvider(class) {
		hop = "cpa_to_provider"
		e.UpstreamStatusCode = nil
	} else if e.UpstreamSentAt == nil && upstreamStatus == 0 && strings.HasPrefix(class, "cpa.") {
		hop = "cpa_to_provider"
		e.UpstreamStatusCode = nil
	} else if upstreamStatus >= 400 || ProviderFailureBody(body) {
		hop = "provider_to_cpa"
	} else if e.ProxyError != nil && strings.TrimSpace(body) == "" {
		hop = "cpa_to_client"
	}
	if hop != "" {
		e.FailureHop = &hop
	}
}

// refusedBeforeProvider reports classes CPA assigns after choosing a route but
// before contacting the provider.
func refusedBeforeProvider(class string) bool {
	return class == "client.safeguard_rejected" || class == "cpa.safeguard_failed" || class == "cpa.credential_unavailable"
}

func valueOrEmpty(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

// Completed excludes partial canceled output from completion and latency samples.
func (e Event) Completed() bool { return e.Succeeded && e.Outcome != "canceled" }

// EventOutcomeSQL mirrors the narrow legacy branch above for filtering before
// pagination. Request-level proxy errors deliberately do not participate.
const EventOutcomeSQL = `COALESCE(outcome, CASE WHEN succeeded = 1 THEN 'succeeded'
WHEN trim(upstream_error_body) = 'context canceled'
OR trim(upstream_error_body) GLOB 'Post "*": context canceled'
OR trim(upstream_error_body) GLOB 'Get "*": context canceled' THEN 'canceled' ELSE 'failed' END)`
