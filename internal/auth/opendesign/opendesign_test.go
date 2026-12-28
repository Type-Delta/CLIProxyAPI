package opendesign

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name+".json"))
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func TestDeviceFlowAndPreflight(t *testing.T) {
	pending := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/cli/device-authorizations":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write(fixture(t, "device-create"))
		case strings.HasSuffix(r.URL.Path, "/token"):
			if pending {
				pending = false
				_, _ = w.Write(fixture(t, "device-token-approved"))
			} else {
				_, _ = w.Write(fixture(t, "device-token-approved"))
			}
		case r.URL.Path == "/api/v1/workspaces/current":
			_, _ = w.Write(fixture(t, "workspaces-current"))
		case r.URL.Path == "/api/v1/workspaces/s7a8vlfqbtfqdwqll0eo7jq4/billing/preflight":
			_, _ = w.Write(fixture(t, "preflight"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	client := NewClientWithHTTPClient(srv.Client(), srv.URL+"/api/v1")
	device, err := client.CreateDeviceAuthorization(context.Background(), "test")
	if err != nil || device.DeviceID == "" {
		t.Fatalf("create: %v %#v", err, device)
	}
	token, err := Poll(context.Background(), client, device)
	if err != nil || token.RuntimeKey == "" {
		t.Fatalf("poll: %v %#v", err, token)
	}
	preflight, err := client.Preflight(context.Background(), token.ControlKey, "s7a8vlfqbtfqdwqll0eo7jq4")
	if err != nil {
		t.Fatal(err)
	}
	bars, err := preflight.Bars()
	if err != nil || len(bars) != 2 {
		t.Fatalf("bars: %v %#v", err, bars)
	}
	if bars[0].ID != "opendesign-five-hour" || bars[1].ID != "opendesign-weekly" {
		t.Fatalf("ids: %#v", bars)
	}
}
func TestErrorKind(t *testing.T) {
	if ErrorKind(403, "tier_model_not_entitled") != "model" {
		t.Fatal("model classification")
	}
	if ErrorKind(403, "insufficient_balance") != "quota" {
		t.Fatal("quota classification")
	}
	if ErrorKind(401, "invalid_api_key") != "auth" {
		t.Fatal("auth classification")
	}
}

func TestPreflightBarsAcceptDecimalCredits(t *testing.T) {
	p := &Preflight{}
	p.CodingPlan.Eligible = true
	p.CodingPlan.Windows = []PreflightWindow{
		{DurationSeconds: 18000, UsedCredits: "12.50", LimitCredits: "50.00"},
		{DurationSeconds: 604800, UsedCredits: "abc", LimitCredits: "10"},
	}
	if _, err := p.Bars(); err == nil || !strings.Contains(err.Error(), `"abc"`) {
		t.Fatalf("Bars() error = %v, want invalid used credits", err)
	}
	p.CodingPlan.Windows = p.CodingPlan.Windows[:1]
	bars, err := p.Bars()
	if err != nil {
		t.Fatalf("Bars() error = %v", err)
	}
	if len(bars) != 1 || bars[0].ID != "opendesign-five-hour" || bars[0].RemainingPercent != 75 || bars[0].Used != 13 || bars[0].Limit != 50 {
		t.Fatalf("bars = %+v", bars)
	}
}

func TestDiscoverEligibleWorkspaces(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/workspaces":
			_, _ = w.Write([]byte(`{"items":[
				{"workspaceId":"ws-free","workspaceName":"Free Team","workspaceType":"team","role":"owner","lifecycleState":"active"},
				{"workspaceId":"ws-zero-gateway","workspaceName":"Zero Gateway","workspaceType":"team","role":"owner","lifecycleState":"active"},
				{"workspaceId":"ws-payg","workspaceName":"Payg Team","workspaceType":"team","role":"owner","lifecycleState":"active"},
				{"workspaceId":"ws-payg","workspaceName":"Payg Team Dup","workspaceType":"team","role":"owner","lifecycleState":"active"},
				{"workspaceId":"ws-plan","workspaceName":"Go Team","workspaceType":"team","role":"owner","lifecycleState":"active"},
				{"workspaceId":"ws-default-plan","workspaceName":"Personal Go","workspaceType":"personal","isDefault":true,"role":"owner","lifecycleState":"active"},
				{"workspaceId":"ws-archived","workspaceName":"Archived","workspaceType":"team","role":"owner","lifecycleState":"archived"}
			]}`))
		case "/api/v1/workspaces/ws-free/billing/preflight":
			_, _ = w.Write([]byte(`{"workspaceId":"ws-free","balanceUsd":"0.0000","funding":"gateway","fundingCheck":"insufficient","codingPlan":{"eligible":false,"tier":null,"windows":[]}}`))
		case "/api/v1/workspaces/ws-zero-gateway/billing/preflight":
			_, _ = w.Write([]byte(`{"workspaceId":"ws-zero-gateway","balanceUsd":"0.0000","funding":"gateway","fundingCheck":"available","codingPlan":{"eligible":false,"tier":null,"windows":[]}}`))
		case "/api/v1/workspaces/ws-payg/billing/preflight":
			_, _ = w.Write([]byte(`{"workspaceId":"ws-payg","balanceUsd":"5.0000","funding":"gateway","fundingCheck":"available","codingPlan":{"eligible":false,"tier":null,"windows":[]}}`))
		case "/api/v1/workspaces/ws-plan/billing/preflight":
			_, _ = w.Write([]byte(`{"workspaceId":"ws-plan","balanceUsd":"1.0000","funding":"coding_plan","fundingCheck":"available","codingPlan":{"eligible":true,"tier":"go","windows":[{"durationSeconds":18000,"usedCredits":"0","limitCredits":"50000","remainingCredits":"50000"}]}}`))
		case "/api/v1/workspaces/ws-default-plan/billing/preflight":
			_, _ = w.Write([]byte(`{"workspaceId":"ws-default-plan","balanceUsd":"0.0000","funding":"coding_plan","fundingCheck":"available","codingPlan":{"eligible":true,"tier":"go","windows":[{"durationSeconds":18000,"usedCredits":"100","limitCredits":"50000","remainingCredits":"49900"}]}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewClientWithHTTPClient(srv.Client(), srv.URL+"/api/v1")
	got, err := client.DiscoverEligibleWorkspaces(context.Background(), "vela_ctrl_test")
	if err != nil {
		t.Fatalf("DiscoverEligibleWorkspaces error = %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d eligible workspaces, want 3: %+v", len(got), got)
	}
	// Default coding-plan workspace first, then team coding-plan workspace, then gateway balance workspace.
	if got[0].WorkspaceID != "ws-default-plan" || got[1].WorkspaceID != "ws-plan" || got[2].WorkspaceID != "ws-payg" {
		t.Fatalf("unexpected workspace order: %+v", got)
	}
	if got[2].Funding != "gateway" || got[2].BalanceUSD != "5.0000" || got[2].Tier != "" {
		t.Fatalf("unexpected gateway workspace metadata: %+v", got[2])
	}
}

func TestCredentialFileName(t *testing.T) {
	got := CredentialFileName("user@example.com", "ws-123")
	if !strings.HasPrefix(got, "opendesign-user_at_example.com-ws-123-") || !strings.HasSuffix(got, ".json") {
		t.Fatalf("CredentialFileName = %q", got)
	}
	gotNoEmail := CredentialFileName("", "ws-123")
	if !strings.HasPrefix(gotNoEmail, "opendesign-ws-123-") || !strings.HasSuffix(gotNoEmail, ".json") {
		t.Fatalf("CredentialFileName without email = %q", gotNoEmail)
	}
	if CredentialFileName("user@example.com", "ws/a") == CredentialFileName("user@example.com", "ws_a") {
		t.Fatalf("distinct sanitized workspace IDs collided")
	}
	if CredentialFileName("a@example.com-team.net", "prod") == CredentialFileName("a@example.com", "team.net-prod") {
		t.Fatalf("ambiguous account/workspace split collided")
	}
	emptyName := CredentialFileName("", "")
	if !strings.HasPrefix(emptyName, "opendesign-") || !strings.HasSuffix(emptyName, ".json") || len(emptyName) != len("opendesign-")+8+len(".json") {
		t.Fatalf("CredentialFileName empty = %q, want 8-hex hash", emptyName)
	}
	if CredentialFileName("アカウント", "") == CredentialFileName("", "ワークスペース") {
		t.Fatalf("distinct non-ASCII identifiers collided")
	}
}
