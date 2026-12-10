package management

import (
	"strings"
	"testing"

	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestOpenDesignTokenForTargetUsesRuntimeKeyForInferenceHost(t *testing.T) {
	auth := &coreauth.Auth{
		Provider:   "opendesign",
		Metadata:   map[string]any{"control_key": "vela_ctrl_x", "runtime_key": "sk-amr-x"},
		Attributes: map[string]string{"base_url": "https://amr-link.open-design.ai/v1"},
	}
	control := tokenValueForAuth(auth)
	if control != "vela_ctrl_x" {
		t.Fatalf("default token = %q, want control key", control)
	}
	cases := map[string]string{
		"https://amr-api.open-design.ai/api/v1/workspaces/ws/billing/preflight": "vela_ctrl_x",
		"https://amr-link.open-design.ai/v1/models":                             "sk-amr-x",
		"https://AMR-LINK.open-design.ai/v1/chat/completions":                   "sk-amr-x",
		"https://example.com/v1/models":                                         "vela_ctrl_x",
	}
	for target, want := range cases {
		if got := opendesignTokenForTarget(auth, target, control); got != want {
			t.Fatalf("token for %s = %q, want %q", target, got, want)
		}
	}
	other := &coreauth.Auth{Provider: "codex", Metadata: map[string]any{"runtime_key": "sk-amr-x"}}
	if got := opendesignTokenForTarget(other, "https://amr-link.open-design.ai/v1/models", "tok"); got != "tok" {
		t.Fatalf("non-opendesign token = %q, want unchanged", got)
	}
}

func TestOpenDesignListingExposesWorkspaceAndTierButNotKeys(t *testing.T) {
	h := &Handler{}
	auth := &coreauth.Auth{
		ID:         "opendesign-a.json",
		Provider:   "opendesign",
		Metadata:   map[string]any{"type": "opendesign", "workspace_id": "ws-1", "workspace_name": "Team", "tier": "plus", "control_key": "vela_ctrl_x", "runtime_key": "sk-amr-x"},
		Attributes: map[string]string{"path": "/tmp/opendesign-a.json", "auth_kind": "oauth", "control_key": "vela_ctrl_x", "runtime_key": "sk-amr-x", "api_key": "sk-amr-x"},
	}
	entry := h.buildAuthFileEntry(auth, authFileQuotaContext{v8: true})
	if entry["workspace_id"] != "ws-1" || entry["workspace_name"] != "Team" || entry["tier"] != "plus" {
		t.Fatalf("entry identity = %v %v %v", entry["workspace_id"], entry["workspace_name"], entry["tier"])
	}
	if entry["runtime_only"] != false {
		t.Fatalf("runtime_only = %v, want false for a file credential", entry["runtime_only"])
	}
	for key, value := range entry {
		if text, ok := value.(string); ok && (strings.Contains(text, "vela_ctrl_x") || strings.Contains(text, "sk-amr-x")) {
			t.Fatalf("listing field %s leaks a key", key)
		}
	}
}
