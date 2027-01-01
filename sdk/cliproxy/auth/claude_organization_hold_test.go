package auth

import (
	"net/http"
	"testing"
	"time"
)

func TestClaudeOrganizationHoldSkipsQueuedRefresh(t *testing.T) {
	for _, test := range []struct {
		name string
		err  *Error
	}{
		{"organization_on_hold", &Error{HTTPStatus: 400, Message: `{"error":"invalid_grant","error_description":"organization_on_hold"}`}},
		{"organization_disabled", &Error{HTTPStatus: 403, Message: `{"error":{"message":"This organization has been disabled."}}`}},
	} {
		t.Run(test.name, func(t *testing.T) {
			manager := NewManager(nil, nil, nil)
			now := time.Unix(10000, 0)
			registered, err := manager.Register(t.Context(), &Auth{
				ID: "held-oauth", Provider: "claude", Status: StatusActive,
				Metadata: map[string]any{"access_token": "access", "refresh_token": "refresh"},
			})
			if err != nil {
				t.Fatal(err)
			}
			executor := &mockOAuthErrorExecutor{id: "claude", errToReturn: test.err}
			manager.RegisterExecutor(executor)
			_ = manager.recordRefreshFailure(t.Context(), registered.ID, registered, "", registered.CredentialVersion, false, now, test.err)
			got, _ := manager.GetByID(registered.ID)
			if !got.Disabled || got.Status != StatusDisabled || got.RefreshError == nil ||
				got.RefreshError.Code != ClaudeAccountOnHoldErrorCode ||
				authMetadataString(got, "disabled_reason") != ClaudeAccountOnHoldErrorCode {
				t.Fatalf("hold state = %+v, refresh = %+v", got, got.RefreshError)
			}
			job := &authRefreshJob{id: got.ID, registrationEpoch: got.RegistrationEpoch}
			manager.refreshJobs = map[string]*authRefreshJob{got.ID: job}
			if release, started := manager.beginAutoRefreshJob(t.Context(), job); started {
				release()
				t.Fatal("queued refresh started for held credential")
			}
			if manager.shouldRefresh(got, now.Add(time.Hour)) {
				t.Fatal("held credential scheduled for refresh")
			}
			_, _ = manager.refreshAuthForRequestAtEpoch(withBackgroundRefresh(t.Context()), got.ID, "", got.RegistrationEpoch)
			if executor.refreshCalls.Load() != 0 {
				t.Fatal("held credential hit OAuth endpoint")
			}
		})
	}
}

func TestClaudeOrganizationHoldIgnoresStaleCredentialVersion(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	registered, err := manager.Register(t.Context(), &Auth{
		ID: "held-oauth", Provider: "claude", Status: StatusActive,
		Metadata: map[string]any{"access_token": "access", "refresh_token": "refresh"},
	})
	if err != nil {
		t.Fatal(err)
	}
	updated := registered.Clone()
	updated.Metadata["access_token"] = "new-access"
	updated.Metadata["refresh_token"] = "new-refresh"
	if _, err := manager.Update(t.Context(), updated); err != nil {
		t.Fatal(err)
	}
	manager.ObserveClaudeAccountHold(t.Context(), registered, http.StatusForbidden, "This organization has been disabled.")
	if current, _ := manager.GetByID(registered.ID); current.Disabled {
		t.Fatal("a response from the old token disabled the replacement credential")
	}
}
