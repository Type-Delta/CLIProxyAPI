package config

import "testing"

func TestQuotaReserveBypassAllowedEmptyListAllowsAllKeys(t *testing.T) {
	cfg := &Config{SDKConfig: SDKConfig{APIKeys: []APIKeyEntry{
		{Key: "client-a", Label: "alpha"},
		{Key: "client-b", Label: "beta"},
	}}}
	for _, keyID := range []string{APIKeyID("client-a"), APIKeyID("client-b"), "unknown-key-id"} {
		if !cfg.QuotaReserveBypassAllowed(keyID) {
			t.Fatalf("empty allowlist rejected key %q", keyID)
		}
	}
}

func TestQuotaReserveBypassAllowedMatchesKeyIDOrLabel(t *testing.T) {
	cfg := &Config{SDKConfig: SDKConfig{
		APIKeys: []APIKeyEntry{
			{Key: "client-a", Label: "alpha"},
			{Key: "client-b", Label: "beta"},
		},
		QuotaReserveAllowedBypassKeys: []string{APIKeyID("client-a"), "beta"},
	}}
	for _, test := range []struct {
		key  string
		want bool
	}{
		{key: APIKeyID("client-a"), want: true},
		{key: APIKeyID("client-b"), want: true},
		{key: APIKeyID("client-c"), want: false},
		{key: "unknown-key-id", want: false},
		{key: "", want: false},
	} {
		if got := cfg.QuotaReserveBypassAllowed(test.key); got != test.want {
			t.Fatalf("QuotaReserveBypassAllowed(%q) = %v, want %v", test.key, got, test.want)
		}
	}
}

func TestQuotaReserveBypassAllowedLabelsAreExactAndUseAllDuplicateEntries(t *testing.T) {
	cfg := &Config{SDKConfig: SDKConfig{
		APIKeys: []APIKeyEntry{
			{Key: "same-client", Label: "team"},
			{Key: "same-client", Label: " Team "},
		},
		QuotaReserveAllowedBypassKeys: []string{" Team "},
	}}
	keyID := APIKeyID("same-client")
	if !cfg.QuotaReserveBypassAllowed(keyID) {
		t.Fatal("later duplicate-key label was not considered")
	}
	cfg.QuotaReserveAllowedBypassKeys = []string{"TEAM"}
	if cfg.QuotaReserveBypassAllowed(keyID) {
		t.Fatal("label comparison must stay exact rather than case-insensitive")
	}
}

func TestQuotaReserveBypassAllowlistParsesV8AndLegacyPaths(t *testing.T) {
	v8, err := ParseConfigBytes([]byte(`config-version: 8
access:
  api-keys:
    - key: client-a
      label: alpha
  quota-reserve-allowed-bypass-keys: [alpha]
`))
	if err != nil {
		t.Fatalf("parse v8 config: %v", err)
	}
	if got := v8.QuotaReserveAllowedBypassKeys; len(got) != 1 || got[0] != "alpha" {
		t.Fatalf("v8 allowlist = %v", got)
	}
	if !v8.QuotaReserveBypassAllowed(APIKeyID("client-a")) {
		t.Fatal("v8 label allowlist did not resolve the client key")
	}

	legacy, err := ParseConfigBytes([]byte(`api-keys:
  - key: client-a
    label: alpha
quota-reserve-allowed-bypass-keys: [alpha]
`))
	if err != nil {
		t.Fatalf("parse legacy config: %v", err)
	}
	if !legacy.QuotaReserveBypassAllowed(APIKeyID("client-a")) {
		t.Fatal("legacy label allowlist did not resolve the client key")
	}
}
