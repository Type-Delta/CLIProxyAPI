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
