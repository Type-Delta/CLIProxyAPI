package timeline

import (
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"gopkg.in/yaml.v3"
)

func TestConfigTimelineStoresOnlyFieldNames(t *testing.T) {
	const before = `
port: 8317
gemini-api-key:
  - api-key: test-old-secret
    base-url: https://before.example.invalid/test-old-secret
`
	const after = `
port: 8318
auth-dir: /test-new-secret
server:
  server-id: 1ab8c0a2-14a6-4c7b-af5b-2ed59647157a
proxy-url: https://test-user:test-new-secret@after.example.invalid/
api-keys:
  - key: test-new-secret
    label: test-secret-label
gemini-api-key:
  - api-key: test-new-secret
    base-url: https://after.example.invalid/test-new-secret
    pricing-catalog: test-new-secret
    usage-probe: test-secret-label
openai-compatibility:
  - name: test-secret-label
    base-url: https://after.example.invalid/test-new-secret
    api-key-entries:
     - api-key: test-new-secret
oauth-excluded-models:
  'test-secret-label]: secret: https://after.example.invalid': [test-new-secret]
oauth-model-alias:
  'test-secret-label]: secret: https://after.example.invalid':
    - name: test-new-secret
      alias: test-secret-label
oauth-request-scoped-errors:
  'test-secret-label]: secret: https://after.example.invalid':
    - status: 400
      match: [test-new-secret]
      action: retry
oauth-settings:
  'test-secret-label]: secret: https://after.example.invalid':
    - name: test-new-secret
      openapi: true
remote-management:
  secret-key: test-new-secret
  base-url: https://after.example.invalid/test-new-secret
`
	var parsed config.Config
	if err := yaml.Unmarshal([]byte(after), &parsed); err != nil {
		t.Fatal(err)
	}
	now := b1Now
	s := b1Service(t, Options{Now: func() time.Time { return now }})
	s.tick(t.Context())
	s.ConfigChanged([]byte(before), []byte(after), "hash1")
	s.drain()
	now = now.Add(9 * time.Minute)
	s.ConfigChanged([]byte(after), []byte(after+"\ndebug: true\n"), "hash2")
	s.drain()
	now = now.Add(9 * time.Minute)
	s.ConfigChanged([]byte("debug: true"), []byte("debug: false"), "hash3")
	s.drain()
	s.ConfigChanged([]byte("debug: false"), []byte("debug: false\n# no change"), "hash4")
	s.drain()
	events := s.Journal().Select(nil)
	if len(events) != 1 || events[0].Stats["saves"] != 3 {
		t.Fatalf("config saves: %+v", events)
	}
	for _, field := range []string{
		"server.port", "oauth.auth-dir", "requests.proxy-url", "access.api-keys", "api-keys.gemini",
		"api-keys.openai-compatibility", "oauth.excluded-models", "oauth.model-alias", "oauth.request-scoped-errors",
		"oauth.settings", "management.secret-key", "management.base-url", "observability.logs.debug",
	} {
		if !slices.Contains(events[0].Changes, Change{Field: field}) {
			t.Errorf("missing %q from %v", field, events[0].Changes)
		}
	}
	data, err := os.ReadFile(s.options.Path)
	if err != nil {
		t.Fatal(err)
	}
	for _, sensitive := range []string{"test-old-secret", "test-new-secret", "test-secret-label", "test-user", "https://", "example.invalid"} {
		if strings.Contains(string(data), sensitive) {
			t.Errorf("config data %q reached the journal", sensitive)
		}
	}
}
