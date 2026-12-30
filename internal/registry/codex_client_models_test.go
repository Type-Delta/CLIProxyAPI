package registry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
)

type codexClientModelsPayload struct {
	Models []map[string]any `json:"models"`
}

func TestCodexEffortUpdatesFollowClientCatalog(t *testing.T) {
	const id = "test-effort"
	original := GetCodexClientModelsJSON()
	t.Cleanup(func() {
		if _, err := codexCatalogUpdater.publish(original); err != nil {
			t.Error(err)
		}
		if _, err := publishCatalogBytes(embeddedModelsJSON); err != nil {
			t.Error(err)
		}
	})

	// Legacy plan flags must not override the client template in either direction.
	general := ojson.NewDoc(slices.Clone(embeddedModelsJSON))
	for plan, models := range map[string]string{
		"codex-free": `[{"id":"test-effort","support_configuration_update":true}]`,
		"codex-team": `[{"id":"test-effort","support_configuration_update":false}]`,
		"codex-plus": `[{"id":"test-effort"}]`,
		"codex-pro":  `[{"id":"test-effort"}]`,
	} {
		if err := general.SetRaw(plan, models); err != nil {
			t.Fatal(err)
		}
	}
	raw := general.Bytes()
	if _, err := publishCatalogBytes(raw); err != nil {
		t.Fatal(err)
	}

	for i, tc := range []struct {
		name, slug string
		flag       *bool
		want       bool
	}{
		{"enabled", id, new(true), true},
		{"metadata only", id, new(true), true},
		{"disabled", id, new(false), false},
		{"reenabled", id, new(true), true},
		{"missing flag", id, nil, false},
		{"different slug", id + "-other", new(true), false},
		{"different case", "TEST-EFFORT", new(true), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := getModels()
			previous := before.CodexPro[0].SupportConfigurationUpdate
			// Vary priority to advance the template revision even when support is unchanged.
			client := ojson.NewDoc(testCodexClientCatalog(t, testCodexClientModel(tc.slug, i)))
			if tc.flag != nil {
				if err := client.Set("models.0.supports_reasoning_effort_updates", *tc.flag); err != nil {
					t.Fatal(err)
				}
			}
			revision := GetCodexClientModelsRevision()
			providers, err := codexCatalogUpdater.publish(client.Bytes())
			if err != nil || slices.Contains(providers, "codex") != (previous != tc.want) {
				t.Fatalf("client refresh = (%v, %v), want codex change %t", providers, err, previous != tc.want)
			}
			if GetCodexClientModelsRevision() != revision+1 || before.CodexPro[0].SupportConfigurationUpdate != previous {
				t.Fatal("client refresh lost a revision or changed the previous snapshot")
			}
			if info := LookupStaticModelInfoByChannel(id, "codex"); info == nil || info.SupportConfigurationUpdate != tc.want {
				t.Fatalf("static model after refresh = %+v, want support %t", info, tc.want)
			}
			if providers, err = publishCatalogBytes(raw); err != nil || slices.Contains(providers, "codex") {
				t.Fatalf("reloading the same plan definitions changed support: %v, %v", providers, err)
			}
			for plan, models := range map[string][]*ModelInfo{
				"free": GetCodexFreeModels(), "team": GetCodexTeamModels(),
				"plus": GetCodexPlusModels(), "pro": GetCodexProModels(),
			} {
				if info := findStaticModel(models, id); info == nil || info.SupportConfigurationUpdate != tc.want {
					t.Fatalf("%s model = %+v, want support %t", plan, info, tc.want)
				}
			}
		})
	}
}

func TestFetchCodexClientPromptResolvesIncludeStrFromPinnedRelease(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/":
			_, _ = w.Write([]byte(`{"tag_name":"rust-v0.178.0"}`))
		case "/rust-v0.178.0/codex-rs/models-manager/src/model_info.rs":
			_, _ = w.Write([]byte(`pub const BASE_INSTRUCTIONS: &str = include_str!("../prompt.md");`))
		case "/rust-v0.178.0/codex-rs/models-manager/prompt.md":
			_, _ = w.Write([]byte("You are Codex, a test prompt."))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	data, source, err := fetchCodexClientPrompt(context.Background(), server.URL)
	if err != nil {
		t.Fatalf("fetchCodexClientPrompt: %v", err)
	}
	if string(data) != "You are Codex, a test prompt." || source != server.URL+"/rust-v0.178.0/codex-rs/models-manager/prompt.md" {
		t.Fatalf("prompt = %q from %q", data, source)
	}
}

func TestPublishCodexClientPromptKeepsLastValidValue(t *testing.T) {
	previous, _ := GetCodexClientGenericInstructions()
	if err := publishCodexClientPrompt([]byte("You are Codex, a valid test prompt."), "test"); err != nil {
		t.Fatalf("publish valid prompt: %v", err)
	}
	t.Cleanup(func() { _ = publishCodexClientPrompt([]byte(previous), "test cleanup") })
	if err := publishCodexClientPrompt([]byte("not a prompt"), "test invalid"); err == nil {
		t.Fatal("publish invalid prompt succeeded")
	}
	got, _ := GetCodexClientGenericInstructions()
	if got != "You are Codex, a valid test prompt." {
		t.Fatalf("prompt after invalid publish = %q", got)
	}
}

func TestCodexModelPromptRefreshKeepsLastValidCatalog(t *testing.T) {
	previous := GetCodexModelPrompts()
	t.Cleanup(func() {
		codexClientPromptStore.mu.Lock()
		codexClientPromptStore.models = previous
		codexClientPromptStore.mu.Unlock()
	})
	const catalog = `{"models":[{"slug":"gpt-test-prompt","base_instructions":"","model_messages":{"instructions_template":"Exact official prompt","instructions_variables":{"a":"b"}}}]}`
	var broken atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/":
			_, _ = w.Write([]byte(`{"tag_name":"rust-v0.180.0"}`))
		case "/rust-v0.180.0/codex-rs/models-manager/models.json":
			if broken.Load() {
				_, _ = w.Write([]byte(`{"models":[]}`))
				return
			}
			_, _ = w.Write([]byte(catalog))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	updater := &catalogUpdater{fetchWithSource: codexModelPromptUpdater.fetchWithSource, publish: publishCodexModelPrompts}
	got, errRefresh := updater.refreshOnDemand(context.Background(), server.URL, nil)
	if errRefresh != nil || !got.Refreshed || !strings.HasSuffix(got.Source, "/rust-v0.180.0/codex-rs/models-manager/models.json") {
		t.Fatalf("refresh = %+v, %v", got, errRefresh)
	}
	prompt := GetCodexModelPrompts().Lookup("gpt-test-prompt")
	if prompt.Base != "" || prompt.Template != "Exact official prompt" || string(prompt.Variables) != `{"a":"b"}` {
		t.Fatalf("wrong prompt: %+v", prompt)
	}
	prompt.Variables[0] = 'x'
	broken.Store(true)
	if _, errRefresh = updater.refreshOnDemand(context.Background(), server.URL, nil); errRefresh == nil {
		t.Fatal("invalid release replaced the prompt snapshot")
	}
	kept := GetCodexModelPrompts().Lookup("gpt-test-prompt")
	if kept.Template != "Exact official prompt" || string(kept.Variables) != `{"a":"b"}` {
		t.Fatalf("refresh failure changed the snapshot: %+v", kept)
	}
}

func TestEmbeddedCodexClientModelsCatalogIsValid(t *testing.T) {
	data, revision := GetCodexClientModelsSnapshot()
	if revision == 0 {
		t.Fatal("embedded Codex client model catalog revision = 0, want non-zero")
	}
	if err := ValidateCodexClientModelsJSON(data); err != nil {
		t.Fatalf("embedded Codex client model catalog is invalid: %v", err)
	}

	data[0] ^= 0xff
	second, secondRevision := GetCodexClientModelsSnapshot()
	if secondRevision != revision {
		t.Fatalf("snapshot revision = %d, want %d", secondRevision, revision)
	}
	if err := ValidateCodexClientModelsJSON(second); err != nil {
		t.Fatalf("mutating returned snapshot changed stored catalog: %v", err)
	}
}

func TestEmbeddedCodexClientModelsCatalogOmitsAudioForGPT62SolAndGPT55(t *testing.T) {
	data, _ := GetCodexClientModelsSnapshot()
	var payload codexClientModelsPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		t.Fatalf("unmarshal embedded catalog: %v", err)
	}

	bySlug := make(map[string]map[string]any, len(payload.Models))
	for _, model := range payload.Models {
		if slug, ok := model["slug"].(string); ok {
			bySlug[slug] = model
		}
	}

	for _, slug := range []string{"gpt-6.2-sol", "gpt-5.5"} {
		model, exists := bySlug[slug]
		if !exists {
			t.Fatalf("embedded catalog missing %s", slug)
		}
		mods, ok := model["input_modalities"].([]any)
		if !ok || len(mods) != 2 || mods[0] != "text" || mods[1] != "image" {
			t.Fatalf("embedded %s input_modalities = %#v, want [text image]", slug, model["input_modalities"])
		}
	}
}

func TestEmbeddedCodexClientModelsCatalogIncludesAstra63FullContextWindow(t *testing.T) {
	data, _ := GetCodexClientModelsSnapshot()
	var payload codexClientModelsPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		t.Fatalf("unmarshal embedded catalog: %v", err)
	}

	var model map[string]any
	for _, candidate := range payload.Models {
		if candidate["slug"] == "gpt-6.3-astra" {
			if model != nil {
				t.Fatal("embedded catalog contains duplicate gpt-6.3-astra entries")
			}
			model = candidate
		}
	}
	if model == nil {
		t.Fatal("embedded catalog missing gpt-6.3-astra")
	}
	if got, ok := model["context_window"].(float64); !ok || got != 1050000 {
		t.Fatalf("gpt-6.3-astra context_window = %v, want 1050000", model["context_window"])
	}
	if got, ok := model["max_context_window"].(float64); !ok || got != 1050000 {
		t.Fatalf("gpt-6.3-astra max_context_window = %v, want 1050000", model["max_context_window"])
	}
	if got, ok := model["minimal_client_version"].(string); !ok || got != "0.177.0" {
		t.Fatalf("gpt-6.3-astra minimal_client_version = %v, want 0.177.0", model["minimal_client_version"])
	}
	if supported, _ := model["supported_in_api"].(bool); !supported {
		t.Fatal("gpt-6.3-astra is not marked supported_in_api")
	}
}

func TestValidateCodexClientModelsJSON(t *testing.T) {
	validDefault := testCodexClientModel("gpt-5.5", 1)
	validOther := testCodexClientModel("gpt-5.6-sol", 2)
	emptySlug := testCodexClientModel("gpt-5.5", 1)
	emptySlug["slug"] = ""
	missingField := testCodexClientModel("gpt-5.5", 1)
	delete(missingField, "base_instructions")
	wrongFieldType := testCodexClientModel("gpt-5.5", 1)
	wrongFieldType["context_window"] = "372000"
	unsupportedDefault := testCodexClientModel("gpt-5.5", 1)
	unsupportedDefault["default_reasoning_level"] = "high"

	tests := []struct {
		name string
		raw  []byte
	}{
		{name: "malformed", raw: []byte(`{"models":`)},
		{name: "empty", raw: []byte(`{"models":[]}`)},
		{name: "empty slug", raw: testCodexClientCatalog(t, emptySlug)},
		{name: "duplicate slug", raw: testCodexClientCatalog(t, validDefault, validDefault)},
		{name: "missing required field", raw: testCodexClientCatalog(t, missingField)},
		{name: "wrong required field type", raw: testCodexClientCatalog(t, wrongFieldType)},
		{name: "default reasoning level not supported", raw: testCodexClientCatalog(t, unsupportedDefault)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := ValidateCodexClientModelsJSON(tt.raw); err == nil {
				t.Fatal("ValidateCodexClientModelsJSON() error = nil, want error")
			}
		})
	}

	valid := testCodexClientCatalog(t, validDefault, validOther)
	if err := ValidateCodexClientModelsJSON(valid); err != nil {
		t.Fatalf("valid catalog rejected: %v", err)
	}
	withoutGPT55 := testCodexClientCatalog(t, validOther)
	if err := ValidateCodexClientModelsJSON(withoutGPT55); err != nil {
		t.Fatalf("valid catalog without gpt-5.5 rejected: %v", err)
	}
}

func TestLoadCodexClientModelsRejectsInvalidWithoutReplacing(t *testing.T) {
	original, _ := GetCodexClientModelsSnapshot()
	t.Cleanup(func() {
		if _, err := loadCodexClientModelsFromBytes(original, "test cleanup"); err != nil {
			t.Fatalf("restore original catalog: %v", err)
		}
	})

	valid := testCodexClientCatalog(t, testCodexClientModel("gpt-5.5", 1))
	changed, err := loadCodexClientModelsFromBytes(valid, "test")
	if err != nil {
		t.Fatalf("load valid catalog: %v", err)
	}
	if !changed {
		t.Fatal("load valid catalog changed = false, want true")
	}
	beforeInvalid, revision := GetCodexClientModelsSnapshot()

	if _, err = loadCodexClientModelsFromBytes([]byte(`{"models":[]}`), "test invalid"); err == nil {
		t.Fatal("load invalid catalog error = nil, want error")
	}
	afterInvalid, afterRevision := GetCodexClientModelsSnapshot()
	if string(afterInvalid) != string(beforeInvalid) {
		t.Fatal("invalid catalog replaced current snapshot")
	}
	if afterRevision != revision {
		t.Fatalf("revision after invalid catalog = %d, want %d", afterRevision, revision)
	}
}

func TestFetchCodexClientModelsFallsBackToNextURL(t *testing.T) {
	invalidServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-5.6-sol"}]}`))
	}))
	defer invalidServer.Close()

	validCatalog := testCodexClientCatalog(t, testCodexClientModel("gpt-5.5", 1))
	validServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("method = %s, want GET", r.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(validCatalog)
	}))
	defer validServer.Close()

	previousURLs := codexClientModelsURLs
	codexClientModelsURLs = []string{invalidServer.URL, validServer.URL}
	t.Cleanup(func() { codexClientModelsURLs = previousURLs })

	data, sourceURL := fetchCodexClientModelsFromRemote(context.Background())
	if sourceURL != validServer.URL {
		t.Fatalf("source URL = %q, want %q", sourceURL, validServer.URL)
	}
	if string(data) != string(validCatalog) {
		t.Fatalf("catalog = %s, want %s", data, validCatalog)
	}
}

func TestRefreshCodexClientModelsKeepsLastValidSnapshot(t *testing.T) {
	original, _ := GetCodexClientModelsSnapshot()
	previousURLs := codexClientModelsURLs
	t.Cleanup(func() {
		codexClientModelsURLs = previousURLs
		if _, err := loadCodexClientModelsFromBytes(original, "test cleanup"); err != nil {
			t.Fatalf("restore original catalog: %v", err)
		}
	})

	lastValid := testCodexClientCatalog(t, testCodexClientModel("gpt-5.5", 1))
	if _, err := loadCodexClientModelsFromBytes(lastValid, "test last valid"); err != nil {
		t.Fatalf("load last valid catalog: %v", err)
	}

	tests := []struct {
		name       string
		statusCode int
		body       string
	}{
		{name: "remote files missing", statusCode: http.StatusNotFound},
		{name: "remote JSON malformed", statusCode: http.StatusOK, body: `{"models":`},
		{name: "remote JSON incomplete", statusCode: http.StatusOK, body: `{"models":[{"slug":"gpt-5.5"}]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			servers := make([]*httptest.Server, 0, 2)
			urls := make([]string, 0, 2)
			for range 2 {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(tt.statusCode)
					_, _ = w.Write([]byte(tt.body))
				}))
				servers = append(servers, server)
				urls = append(urls, server.URL)
			}
			defer func() {
				for _, server := range servers {
					server.Close()
				}
			}()

			before, revision := GetCodexClientModelsSnapshot()
			codexClientModelsURLs = urls
			tryRefreshCodexClientModels(context.Background(), "test refresh")
			after, afterRevision := GetCodexClientModelsSnapshot()
			if string(after) != string(before) {
				t.Fatal("failed remote refresh replaced last valid catalog")
			}
			if afterRevision != revision {
				t.Fatalf("revision after failed refresh = %d, want %d", afterRevision, revision)
			}
		})
	}
}

func testCodexClientModel(slug string, priority int) map[string]any {
	return map[string]any{
		"slug":                       slug,
		"display_name":               "Test " + slug,
		"description":                "Test model",
		"base_instructions":          "Test instructions",
		"minimal_client_version":     "0.144.0",
		"visibility":                 "list",
		"context_window":             372000,
		"max_context_window":         372000,
		"priority":                   priority,
		"default_reasoning_level":    "medium",
		"supported_reasoning_levels": []map[string]any{{"effort": "medium", "description": "Balanced"}},
	}
}

func testCodexClientCatalog(t *testing.T, models ...map[string]any) []byte {
	t.Helper()
	data, err := json.Marshal(map[string]any{"models": models})
	if err != nil {
		t.Fatalf("marshal test Codex client catalog: %v", err)
	}
	return data
}

func TestCodexClientPersistentTemplateRefresh(t *testing.T) {
	original, _ := GetCodexClientModelsSnapshot()
	t.Cleanup(func() {
		if _, err := loadCodexClientModelsFromBytes(original, "restore"); err != nil {
			t.Fatal(err)
		}
	})
	template, ok := CodexClientPersistentTemplate("GPT-6.3-ASTRA")
	if !ok || template.Instructions == "" || template.BudgetInstructions == "" || template.DeadlineTemplate == "" {
		t.Fatal("missing embedded persistent prompts")
	}
	model := testCodexClientModel("new-model", 1)
	budget := map[string]any{"instructions": "budget", "deadline_template": "Due {{ deadline }}"}
	model["model_messages"] = map[string]any{"persistent_instructions": "work", "persistent_turn_budget": budget}
	load := func() {
		t.Helper()
		if _, err := loadCodexClientModelsFromBytes(testCodexClientCatalog(t, model), "test"); err != nil {
			t.Fatal(err)
		}
	}
	load()
	if _, ok = CodexClientPersistentTemplate("gpt-6.3-astra"); ok {
		t.Fatal("stale template survived catalog refresh")
	}
	template, ok = CodexClientPersistentTemplate("new-model")
	if !ok || template.Instructions != "work" || template.BudgetInstructions != "budget" || template.DeadlineTemplate != "Due {{ deadline }}" {
		t.Fatalf("unexpected template: %+v", template)
	}
	for key, value := range map[string]any{
		"instructions": " ", "deadline_template": "missing placeholder",
	} {
		old := budget[key]
		budget[key] = value
		load()
		if _, ok = CodexClientPersistentTemplate("new-model"); ok {
			t.Errorf("invalid %s accepted", key)
		}
		budget[key] = old
	}
}
