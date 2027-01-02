package management

import (
	"errors"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"golang.org/x/crypto/bcrypt"
	"gopkg.in/yaml.v3"
)

const managementScopeContextKey = "management.scope"

func (h *Handler) GetManagementSession(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, gin.H{"scope": c.GetString(managementScopeContextKey)})
}

// readOnlyManagementRoute deliberately rejects unknown routes, legacy routes,
// plugin dispatch, config subpaths, credential downloads, and GET operations that start work.
func readOnlyManagementRoute(c *gin.Context) bool {
	path := strings.TrimPrefix(c.FullPath(), "/v8/management")
	if path == c.FullPath() {
		return false
	}
	if c.Request.Method == http.MethodPost {
		return path == "/analytics/query" || path == "/analytics/exports" || path == "/telemetry/query" || path == "/requests/api-call" || path == "/plugins/:id/quota" || path == "/routing/dry-run"
	}
	if c.Request.Method != http.MethodGet {
		return false
	}
	switch path {
	case "/observability/requests/in-flight", "/live-requests", "/live-requests/stream", "/overview", "/server/latest-version", "/server/server-id", "/observability/logs", "/observability/logs/errors",
		"/observability/logs/errors/:name", "/observability/logs/requests/:id", "/observability/usage/api-keys",
		"/plugins/:id/quota", "/session", "/capabilities", "/api-keys", "/storage", "/credentials", "/credentials/models",
		"/routing/model-definitions/:channel", "/routing/credentials", "/telemetry/health", "/telemetry/schema",
		"/models/inventory",
		"/analytics/health", "/analytics/summary", "/analytics/timeseries", "/analytics/dimensions",
		"/analytics/events", "/analytics/events/:attempt_id", "/analytics/attempts/:attempt_id", "/analytics/pricing",
		"/analytics/pricing/catalog-providers", "/analytics/pricing/reprice/jobs", "/analytics/pricing/reprice/jobs/:job_id", "/analytics/providers", "/analytics/quotas",
		"/analytics/quota-history", "/analytics/keys", "/analytics/leaderboard", "/analytics/request-health", "/analytics/query",
		"/analytics/benchmarks", "/analytics/benchmarks/results", "/analytics/benchmarks/logs", "/analytics/benchmarks/models",
		"/analytics/benchmarks/logs/telemetry", "/analytics/benchmarks/stream",
		"/analytics/timeline", "/analytics/timeline/index", "/analytics/timeline/events/:id":
		return true
	}
	return false
}

func (h *Handler) ListManagementKeys(c *gin.Context) {
	h.mu.Lock()
	defer h.mu.Unlock()
	keys := append([]config.ManagementKey{}, h.cfg.RemoteManagement.Keys...)
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, gin.H{"keys": keys})
}

func (h *Handler) CreateManagementKey(c *gin.Context) { h.writeManagementKey(c, false) }
func (h *Handler) PatchManagementKey(c *gin.Context)  { h.writeManagementKey(c, true) }

func (h *Handler) writeManagementKey(c *gin.Context, patch bool) {
	var body struct {
		Name  *string `json:"name"`
		Key   *string `json:"key"`
		Scope *string `json:"scope"`
	}
	if c.ShouldBindJSON(&body) != nil || (!patch && (body.Name == nil || body.Key == nil || body.Scope == nil)) ||
		(body.Name != nil && strings.TrimSpace(*body.Name) == "") || (body.Key != nil && (*body.Key == "" || len(*body.Key) > 72)) ||
		(body.Scope != nil && !config.ValidManagementScope(*body.Scope)) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid management key"})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	// Read the persisted model before editing: h.cfg can include runtime-owned fields
	// or lag a disk change. The ordinary config writer preserves unrelated settings.
	next, onDisk, ok := h.loadManagementWriteConfigLocked(c)
	if !ok {
		return
	}
	index := -1
	entry := config.ManagementKey{ID: uuid.NewString()}
	if patch {
		for i, key := range next.RemoteManagement.Keys {
			if key.ID == c.Param("id") {
				index = i
				entry = key
				break
			}
		}
		if index == -1 {
			c.JSON(http.StatusNotFound, gin.H{"error": "management key not found"})
			return
		}
	}
	if body.Name != nil {
		entry.Name = strings.TrimSpace(*body.Name)
	}
	if body.Scope != nil {
		entry.Scope = *body.Scope
	}
	if body.Key != nil {
		hashed, err := bcrypt.GenerateFromPassword([]byte(*body.Key), bcrypt.DefaultCost)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid management key"})
			return
		}
		entry.SecretKey = string(hashed)
	}
	if patch {
		next.RemoteManagement.Keys[index] = entry
	} else {
		next.RemoteManagement.Keys = append(next.RemoteManagement.Keys, entry)
	}
	if !h.saveManagementKeysLocked(c, onDisk, next) {
		return
	}
	c.JSON(http.StatusOK, entry)
}

func (h *Handler) DeleteManagementKey(c *gin.Context) {
	h.mu.Lock()
	defer h.mu.Unlock()
	next, onDisk, ok := h.loadManagementWriteConfigLocked(c)
	if !ok {
		return
	}
	for i, key := range next.RemoteManagement.Keys {
		if key.ID == c.Param("id") {
			next.RemoteManagement.Keys = append(next.RemoteManagement.Keys[:i], next.RemoteManagement.Keys[i+1:]...)
			if h.saveManagementKeysLocked(c, onDisk, next) {
				c.JSON(http.StatusOK, gin.H{"status": "ok"})
			}
			return
		}
	}
	c.JSON(http.StatusNotFound, gin.H{"error": "management key not found"})
}

func (h *Handler) loadManagementWriteConfigLocked(c *gin.Context) (*config.Config, *config.ConfigFileSnapshot, bool) {
	onDisk, err := config.ReadConfigFileSnapshot(h.configFilePath)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "read_failed"})
		return nil, nil, false
	}
	next, err := config.ParseConfigBytes(onDisk.Bytes())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "invalid_config"})
		return nil, nil, false
	}
	return next, onDisk, true
}

func (h *Handler) saveManagementKeysLocked(c *gin.Context, onDisk *config.ConfigFileSnapshot, next *config.Config) bool {
	raw, _, commented, err := config.NormalizeConfigLayoutSilent(onDisk.Bytes(), true)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "invalid_config"})
		return false
	}
	doc, err := config.DecodeFirstConfigDocument(raw)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "invalid_config"})
		return false
	}
	root := doc.Content[0]
	management := configV8Node(root, []string{"management"})
	if management == nil {
		management = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		root.Content = append(root.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "management"}, management)
	}
	var keys yaml.Node
	if keys.Encode(next.RemoteManagement.Keys) != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "encode_failed"})
		return false
	}
	if current := configV8Node(management, []string{"keys"}); current != nil {
		// Keep comments and layout on surviving entries and scalar fields.
		for i, entry := range next.RemoteManagement.Keys {
			for _, old := range current.Content {
				id := configV8Node(old, []string{"id"})
				if id == nil || id.Value != entry.ID {
					continue
				}
				merged := cloneConfigV8Node(old)
				for _, field := range []string{"id", "name", "secret-key", "scope"} {
					value := configV8Node(keys.Content[i], []string{field})
					if previous := configV8Node(merged, []string{field}); previous != nil {
						previous.Value, previous.Tag = value.Value, value.Tag
					} else {
						merged.Content = append(merged.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: field}, value)
					}
				}
				keys.Content[i] = merged
				break
			}
		}
		keys.HeadComment, keys.LineComment, keys.FootComment = current.HeadComment, current.LineComment, current.FootComment
		*current = keys
	} else {
		management.Content = append(management.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "keys"}, &keys)
	}
	raw, err = config.ReplaceFirstConfigDocument(raw, doc)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "write_failed"})
		return false
	}
	saved, errSave := config.WriteConfigFileCAS(h.configFilePath, onDisk, raw)
	if errors.Is(errSave, config.ErrConfigFileChanged) {
		c.JSON(http.StatusConflict, gin.H{"error": "config_changed"})
		return false
	}
	if errSave != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "write_failed"})
		return false
	}
	config.WarnUnrecognizedV8Sections(commented)
	next.SourceHash = saved.SourceHash()
	next.Home = h.cfg.Home
	h.cfg = next
	h.reloadConfigAfterManagementSaveAsync(c.Request.Context(), h.reloadSnapshotConfigLocked())
	return true
}

func sanitizeReadOnlyCredentials(c *gin.Context, files []gin.H) {
	if !isReadOnlyManagement(c) {
		return
	}
	// Preserve quota identifiers and observations without exposing arbitrary
	// provider-owned metadata, error messages, bypass API keys, or filesystem paths.
	allowed := map[string]bool{}
	for _, field := range []string{"id", "auth_index", "name", "display_name", "type", "provider", "label", "status", "disabled", "unavailable", "runtime_only", "source", "size", "success", "failed", "recent_requests", "quota", "quota_reserve", "quota_reserve_state", "quota_reserve_bypassable", "load_in_flight", "load_in_flight_self", "load_limit", "load_limit_effective", "load_limit_source", "load_pool", "load_rpm_used", "load_rpm_used_self", "load_rpm_limit_effective", "load_rpm_limit_source", "load_rpm_pool", "manual_reset_armed", "model_quotas", "supports_quota", "quota_provider", "quota_plugin_id", "email", "project_id", "profile_arn", "account_type", "account", "created_at", "updated_at", "modtime", "last_refresh", "next_retry_after", "cooldowns", "id_token", "usage_probe", "pricing_catalog"} {
		allowed[field] = true
	}
	for _, entry := range files {
		if entry["account_type"] == "api_key" {
			delete(entry, "account")
		}
		for key := range entry {
			if !allowed[key] {
				delete(entry, key)
			}
		}
	}
}
