package registry

import (
	"bytes"
	"context"
	_ "embed"
	"fmt"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/json"
	log "github.com/sirupsen/logrus"
)

const (
	defaultCodexPromptSource = "https://api.github.com/repos/openai/codex/releases/latest"
	maxCodexPromptSize       = 1 << 20
)

//go:embed models/codex_prompt.md
var embeddedCodexPrompt []byte

type codexPromptStore struct {
	mu       sync.RWMutex
	value    string
	revision uint64
	models   CodexModelPrompts
}

var codexClientPromptStore = &codexPromptStore{}

func init() {
	if err := publishCodexClientPrompt(embeddedCodexPrompt, "embed"); err != nil {
		log.Warnf("registry: embedded Codex prompt rejected: %v", err)
	}
}

// GetCodexClientGenericInstructions returns the latest accepted Codex CLI prompt.
func GetCodexClientGenericInstructions() (string, uint64) {
	codexClientPromptStore.mu.RLock()
	defer codexClientPromptStore.mu.RUnlock()
	return codexClientPromptStore.value, codexClientPromptStore.revision
}

func validateCodexClientPrompt(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return fmt.Errorf("Codex prompt is empty")
	}
	if len(data) > maxCodexPromptSize {
		return fmt.Errorf("Codex prompt exceeds %d bytes", maxCodexPromptSize)
	}
	if !strings.HasPrefix(trimmed, "You are") && !strings.HasPrefix(trimmed, "#") {
		return fmt.Errorf("Codex prompt does not start like a prompt")
	}
	return nil
}

func publishCodexClientPrompt(data []byte, source string) error {
	if err := validateCodexClientPrompt(data); err != nil {
		return fmt.Errorf("%s: %w", source, err)
	}
	value := strings.TrimSpace(string(data))
	codexClientPromptStore.mu.Lock()
	defer codexClientPromptStore.mu.Unlock()
	if codexClientPromptStore.value == value {
		return nil
	}
	codexClientPromptStore.value = value
	codexClientPromptStore.revision++
	return nil
}

type codexPromptRelease struct {
	TagName string `json:"tag_name"`
}

// CodexModelPrompt contains the instruction fields from one OpenAI Codex model.
type CodexModelPrompt struct {
	Base      string          `json:"base_instructions"`
	Template  string          `json:"instructions_template"`
	Variables json.RawMessage `json:"instructions_variables"`
}

// CodexModelPrompts is an immutable snapshot of model-specific release prompts.
type CodexModelPrompts struct {
	bySlug map[string]CodexModelPrompt
}

// GetCodexModelPrompts returns the most recent valid OpenAI release snapshot.
func GetCodexModelPrompts() CodexModelPrompts {
	codexClientPromptStore.mu.RLock()
	defer codexClientPromptStore.mu.RUnlock()
	return codexClientPromptStore.models
}

var bundledCodexModelPrompts, _ = parseCodexModelPrompts(embeddedCodexClientModelsJSON)

// GetBundledCodexModelPrompts returns model-specific prompts shipped with CPA.
func GetBundledCodexModelPrompts() CodexModelPrompts {
	return bundledCodexModelPrompts
}

// Lookup returns the exact model's prompt, with an independent copy of its variables.
func (p CodexModelPrompts) Lookup(slug string) CodexModelPrompt {
	prompt := p.bySlug[slug]
	prompt.Variables = bytes.Clone(prompt.Variables)
	return prompt
}

func publishCodexModelPrompts(data []byte) ([]string, error) {
	prompts, errParse := parseCodexModelPrompts(data)
	if errParse != nil {
		return nil, errParse
	}
	codexClientPromptStore.mu.Lock()
	codexClientPromptStore.models = prompts
	codexClientPromptStore.mu.Unlock()
	return nil, nil
}

func parseCodexModelPrompts(data []byte) (CodexModelPrompts, error) {
	var catalog struct {
		Models []struct {
			Slug     string           `json:"slug"`
			Base     string           `json:"base_instructions"`
			Messages CodexModelPrompt `json:"model_messages"`
		} `json:"models"`
	}
	if errDecode := json.Unmarshal(data, &catalog); errDecode != nil {
		return CodexModelPrompts{}, fmt.Errorf("decode Codex model prompts: %w", errDecode)
	}
	prompts := make(map[string]CodexModelPrompt, len(catalog.Models))
	seen := make(map[string]struct{}, len(catalog.Models))
	for _, model := range catalog.Models {
		slug := strings.TrimSpace(model.Slug)
		if slug == "" {
			return CodexModelPrompts{}, fmt.Errorf("Codex model prompt has an empty slug")
		}
		if _, exists := seen[slug]; exists {
			return CodexModelPrompts{}, fmt.Errorf("duplicate Codex model prompt for %q", slug)
		}
		seen[slug] = struct{}{}
		prompt := model.Messages
		prompt.Base = model.Base
		if strings.TrimSpace(prompt.Base) == "" && strings.TrimSpace(prompt.Template) == "" {
			continue
		}
		if raw := bytes.TrimSpace(prompt.Variables); len(raw) != 0 && raw[0] != '{' && !bytes.Equal(raw, []byte("null")) {
			return CodexModelPrompts{}, fmt.Errorf("invalid Codex instruction variables for %q", slug)
		}
		prompts[slug] = prompt
	}
	if len(prompts) == 0 {
		return CodexModelPrompts{}, fmt.Errorf("Codex release has no model prompts")
	}
	return CodexModelPrompts{bySlug: prompts}, nil
}

var codexModelPromptUpdater = &catalogUpdater{
	fetchWithSource: func(ctx context.Context, source string) ([]byte, string, error) {
		modelInfoURL, errURL := fetchCodexReleaseModelInfoURL(ctx, source)
		if errURL != nil {
			return nil, source, errURL
		}
		catalogURL, errCatalogURL := codexPromptURL(modelInfoURL, "../models.json")
		if errCatalogURL != nil {
			return nil, modelInfoURL, errCatalogURL
		}
		data, errRead := readCatalogSource(ctx, catalogURL)
		return data, catalogURL, errRead
	},
	publish: publishCodexModelPrompts,
}

// Explicit prompt files only configure the generic fallback.
func codexModelPromptSource(source string, local bool) string {
	if source == embeddedCatalogSource || source == "disabled" {
		return "disabled"
	}
	if isAbsoluteLocalPath(source) || strings.HasSuffix(strings.ToLower(source), ".md") {
		if local {
			return "disabled"
		}
		return ""
	}
	return source
}

func fetchCodexClientPrompt(ctx context.Context, source string) ([]byte, string, error) {
	if source == embeddedCatalogSource {
		return embeddedCodexPrompt, embeddedCatalogSource, nil
	}
	if source == "" {
		source = defaultCodexPromptSource
	}
	if strings.HasSuffix(strings.ToLower(source), ".md") || isAbsoluteLocalPath(source) {
		data, errRead := readCatalogSource(ctx, source)
		return data, source, errRead
	}
	modelInfoURL, errURL := fetchCodexReleaseModelInfoURL(ctx, source)
	if errURL != nil {
		return nil, source, errURL
	}
	modelInfo, errRead := readCatalogSource(ctx, modelInfoURL)
	if errRead != nil {
		return nil, modelInfoURL, errRead
	}
	if len(modelInfo) > maxCodexPromptSize {
		return nil, modelInfoURL, fmt.Errorf("Codex model_info.rs exceeds %d bytes", maxCodexPromptSize)
	}
	relativePrompt, ok := codexPromptIncludePath(string(modelInfo))
	if !ok {
		return nil, modelInfoURL, fmt.Errorf("Codex model_info.rs has no BASE_INSTRUCTIONS include_str")
	}
	promptURL, errURL := codexPromptURL(modelInfoURL, relativePrompt)
	if errURL != nil {
		return nil, modelInfoURL, errURL
	}
	prompt, errRead := readCatalogSource(ctx, promptURL)
	return prompt, promptURL, errRead
}

func fetchCodexReleaseModelInfoURL(ctx context.Context, source string) (string, error) {
	if source == "" {
		source = defaultCodexPromptSource
	}
	data, errRead := readCatalogSource(ctx, source)
	if errRead != nil {
		return "", errRead
	}
	var release codexPromptRelease
	if errDecode := json.Unmarshal(data, &release); errDecode != nil {
		return "", fmt.Errorf("decode Codex release metadata: %w", errDecode)
	}
	tag := strings.TrimSpace(release.TagName)
	if tag == "" {
		return "", fmt.Errorf("Codex release metadata has no tag_name")
	}
	return codexModelInfoURL(source, tag)
}

func isAbsoluteLocalPath(source string) bool {
	return strings.HasPrefix(source, "/")
}

func codexModelInfoURL(source, tag string) (string, error) {
	parsed, errParse := url.Parse(source)
	if errParse != nil || parsed.Host == "" {
		return "", fmt.Errorf("invalid Codex release source %q", source)
	}
	if parsed.Host == "api.github.com" {
		return "https://raw.githubusercontent.com/openai/codex/" + url.PathEscape(tag) + "/codex-rs/models-manager/src/model_info.rs", nil
	}
	return strings.TrimRight(source, "/") + "/" + url.PathEscape(tag) + "/codex-rs/models-manager/src/model_info.rs", nil
}

func codexPromptIncludePath(source string) (string, bool) {
	marker := "include_str!("
	start := strings.Index(source, marker)
	if start < 0 {
		return "", false
	}
	rest := strings.TrimSpace(source[start+len(marker):])
	if len(rest) < 2 || rest[0] != '"' {
		return "", false
	}
	end := strings.IndexByte(rest[1:], '"')
	if end < 0 {
		return "", false
	}
	return rest[1 : end+1], true
}

func codexPromptURL(modelInfoURL, relative string) (string, error) {
	parsed, errParse := url.Parse(modelInfoURL)
	if errParse != nil {
		return "", errParse
	}
	parsed.Path = path.Join(path.Dir(parsed.Path), relative)
	return parsed.String(), nil
}

type codexPromptUpdaterState struct {
	mu       sync.Mutex
	cancel   context.CancelFunc
	source   string
	proxyURL string
	ctx      context.Context
}

var codexPromptUpdater = &codexPromptUpdaterState{}

func (u *codexPromptUpdaterState) configureWithProxy(ctx context.Context, source, proxyURL string) {
	if ctx == nil {
		ctx = context.Background()
	}
	proxyURL = strings.TrimSpace(proxyURL)
	u.mu.Lock()
	if u.cancel != nil && u.source == source && u.proxyURL == proxyURL && u.ctx != nil && u.ctx.Err() == nil {
		u.mu.Unlock()
		return
	}
	if u.cancel != nil {
		u.cancel()
	}
	refreshCtx, cancel := context.WithCancel(ctx)
	u.cancel, u.source, u.proxyURL, u.ctx = cancel, source, proxyURL, refreshCtx
	u.mu.Unlock()
	go func() {
		u.refresh(refreshCtx, source, proxyURL)
		ticker := time.NewTicker(ModelsRefreshInterval)
		defer ticker.Stop()
		for {
			select {
			case <-refreshCtx.Done():
				return
			case <-ticker.C:
				u.refresh(refreshCtx, source, proxyURL)
			}
		}
	}()
}

func refreshCodexClientPromptOnDemand(ctx context.Context, source, proxyURL string) (CatalogSourceStatus, error) {
	if source == "" || source == "disabled" {
		return CatalogSourceStatus{Source: source, Skipped: true}, nil
	}
	data, resolved, errFetch := fetchCodexClientPrompt(withCatalogProxyURL(ctx, proxyURL), source)
	if errFetch != nil {
		return CatalogSourceStatus{Source: resolved, Error: errFetch.Error()}, errFetch
	}
	if errPublish := publishCodexClientPrompt(data, resolved); errPublish != nil {
		return CatalogSourceStatus{Source: resolved, Error: errPublish.Error()}, errPublish
	}
	return CatalogSourceStatus{Source: resolved, Refreshed: true}, nil
}

func (u *codexPromptUpdaterState) refresh(ctx context.Context, source, proxyURL string) {
	ctx = withCatalogProxyURL(ctx, proxyURL)
	data, resolvedSource, errFetch := fetchCodexClientPrompt(ctx, source)
	if errFetch != nil {
		if ctx.Err() == nil {
			log.Warnf("Codex generic prompt refresh failed; keeping last valid prompt: %v", errFetch)
		}
		return
	}
	if errPublish := publishCodexClientPrompt(data, resolvedSource); errPublish != nil {
		log.Warnf("Codex generic prompt rejected; keeping last valid prompt: %v", errPublish)
		return
	}
	log.Infof("Codex generic prompt refreshed from %s", resolvedSource)
}
