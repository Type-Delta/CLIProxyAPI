package config

import "testing"

func TestBenchmarkAPIKeyIsListedButNeverAuthenticates(t *testing.T) {
	entries, added := WithBenchmarkAPIKey([]APIKeyEntry{{Key: "sk-user", Label: "benchmark"}})
	if !added || len(entries) != 2 || entries[1].Label != "cpa-benchmark" {
		t.Fatalf("entries = %+v", entries)
	}
	if _, again := WithBenchmarkAPIKey(entries); again {
		t.Fatal("the entry was added twice")
	}
	cfg := SDKConfig{APIKeys: entries}
	if err := cfg.ValidateAPIKeyLimits(); err != nil {
		t.Fatal(err)
	}
	if keys := cfg.APIKeyStrings(); len(keys) != 1 || keys[0] != "sk-user" {
		t.Fatalf("authenticating keys = %v", keys)
	}
	if len(WeakAPIKeyIndexes(entries[1:])) != 0 {
		t.Fatal("the managed name was reported as a weak secret")
	}
}
