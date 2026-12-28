package config

import (
	"slices"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestChangedSettingsNamesEverySettingWithoutValues(t *testing.T) {
	parse := func(text string) *Config {
		var cfg Config
		if err := yaml.Unmarshal([]byte(text), &cfg); err != nil {
			t.Fatal(err)
		}
		return &cfg
	}
	before := parse("port: 8317\nanalytics: {enabled: false}\noauth-model-alias: {}\n")
	after := parse(`
port: 8318
shutdown-timeout: 3
analytics: {enabled: true, hot-retention-days: 80}
gemini-api-key: [{api-key: private-value}]
oauth-model-alias: {private-name: [{name: private-value, alias: a}]}
remote-management: {secret-key: private-value}
payload: {default: []}
`)
	want := []string{
		"analytics.enabled", "analytics.hot-retention-days", "api-keys.gemini", "management.secret-key",
		"oauth.model-alias", "server.port", "server.shutdown-timeout",
	}
	if got := ChangedSettings(before, after); !slices.Equal(got, want) {
		t.Fatalf("changed settings = %q, want %q", got, want)
	}
	if got := ChangedSettings(after, after); len(got) != 0 {
		t.Fatalf("unchanged configuration reported %q", got)
	}
}
