package management

import (
	"context"
	"slices"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// The scheduler spreads tasks over provider groups, so a provider that cannot serve the model
// must not count as one of its providers.
func TestBenchmarkAvailabilityNamesOnlyServingProviders(t *testing.T) {
	manager := coreauth.NewManager(nil, nil, nil)
	for _, credential := range []*coreauth.Auth{
		{ID: "benchmark-claude", Provider: "claude", Status: coreauth.StatusActive},
		{ID: "benchmark-antigravity", Provider: "antigravity", Status: coreauth.StatusDisabled, Disabled: true},
		{ID: "benchmark-codex", Provider: "codex", Status: coreauth.StatusActive},
	} {
		if _, err := manager.Register(context.Background(), credential); err != nil {
			t.Fatal(err)
		}
		manager.RegisterExecutor(&refreshRecordExecutor{provider: credential.Provider})
		served := "claude-opus-5-6"
		if credential.Provider == "codex" {
			served = "gpt-6.2-sol"
		}
		registry.GetGlobalRegistry().RegisterClient(credential.ID, credential.Provider, []*registry.ModelInfo{{ID: served}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(credential.ID) })
	}
	info := (&Handler{authManager: manager}).benchmarkAvailability(context.Background(), "claude-opus-5-6", nil)
	if info.State != benchmark.Available || !slices.Equal(info.Providers, []string{"claude"}) {
		t.Fatalf("got %+v", info)
	}
}
