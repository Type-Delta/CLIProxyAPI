package watcher

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestConfigLoadObserverReportsFailureAndRecovery(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	var outcomes []bool
	unobserve := ObserveConfigLoads(path, func(failed bool) { outcomes = append(outcomes, failed) })
	t.Cleanup(unobserve)
	watcher, err := NewWatcher(path, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if errStop := watcher.Stop(); errStop != nil {
			t.Error(errStop)
		}
	})
	write := func(raw string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("port: [invalid")
	watcher.ReloadConfigIfChanged()
	write("port: 8317\nauth-dir: " + dir + "\n")
	watcher.ReloadConfigIfChanged()
	if !slices.Equal(outcomes, []bool{true, false}) {
		t.Fatalf("config load outcomes=%v", outcomes)
	}
	unobserve()
	watcher.ReloadConfigIfChanged()
	if len(outcomes) != 2 {
		t.Fatalf("callback received an event after removal: %v", outcomes)
	}
}
