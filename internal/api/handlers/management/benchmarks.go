package management

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	configaccess "github.com/router-for-me/CLIProxyAPI/v8/internal/access/config_access"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/model"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/routing"
	log "github.com/sirupsen/logrus"
)

const benchmarkMaxBodyBytes = 1 << 20

var errBenchmarkNeedsClientKey = fmt.Errorf("%w: add a client API key first, so CPA does not accept anonymous requests", benchmark.ErrConflict)

// EnableBenchmarks loads the benchmark state and connects its temporary key to
// client authentication and credential selection.
func (h *Handler) EnableBenchmarks(path string) error {
	service, err := benchmark.New(benchmark.Options{Path: path, Usage: h.benchmarkUsage,
		EnsureKey: h.ensureBenchmarkKey, Availability: h.benchmarkAvailability, HTTPClient: &http.Client{Timeout: 30 * time.Second}})
	if err != nil {
		return err
	}
	h.mu.Lock()
	h.benchmarks = service
	h.mu.Unlock()
	configaccess.SetManagedKeyResolver(func(token string) (string, bool) {
		return config.BenchmarkAPIKey, service.KeyValid(token)
	})
	if h.authManager != nil {
		h.authManager.SetClientKeyRule(config.APIKeyID(config.BenchmarkAPIKey), func() *coreauth.ClientKeyRule {
			policy := service.Policy()
			if !policy.Restricts() {
				return nil
			}
			return &coreauth.ClientKeyRule{Builtin: routing.BuiltinBenchmark, Name: policy.Label(),
				Condition: `api-key is "Benchmark"`,
				Rejects:   func(provider, credentialID string) bool { return !policy.Allows(provider, credentialID) }}
		})
	}
	return nil
}

// RunBenchmarksLoop drives the benchmark schedule until ctx ends.
func (h *Handler) RunBenchmarksLoop(ctx context.Context) {
	service := h.benchmarkService()
	if service == nil || (h.authManager != nil && h.authManager.HomeEnabled()) {
		return
	}
	service.Run(ctx)
}

func (h *Handler) benchmarkService() *benchmark.Service {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.benchmarks
}

// ensureBenchmarkKey adds the managed entry to the client key list when missing.
func (h *Handler) ensureBenchmarkKey() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cfg == nil {
		return benchmark.ErrConflict
	}
	if len(h.cfg.APIKeyStrings()) == 0 {
		return errBenchmarkNeedsClientKey
	}
	entries, added := config.WithBenchmarkAPIKey(h.cfg.APIKeys)
	if !added {
		return nil
	}
	next := h.cfg.CloneForRuntime()
	next.APIKeys = entries
	if err := config.SaveConfigPreserveCommentsIfCurrent(h.configFilePath, next, h.cfg.SourceHash, true); err != nil {
		if errors.Is(err, config.ErrConfigFileChanged) {
			return fmt.Errorf("%w: the configuration just changed, try again", benchmark.ErrConflict)
		}
		return fmt.Errorf("save benchmark key: %w", err)
	}
	h.cfg = next
	h.reloadConfigAfterManagementSaveAsync(context.Background(), h.reloadSnapshotConfigLocked())
	return nil
}

// benchmarkShortWait is the longest cooldown a benchmark waits for.
const benchmarkShortWait = 10 * time.Minute

// benchmarkAvailability asks the router which credentials would accept the model.
func (h *Handler) benchmarkAvailability(ctx context.Context, model string, policy *benchmark.Policy) benchmark.Availability {
	if h.authManager == nil {
		return benchmark.Unavailable
	}
	trace, err := h.authManager.DryRunRoute(ctx, routing.DryRunRequest{Model: model, KeyID: config.APIKeyID(config.BenchmarkAPIKey)})
	if err != nil {
		log.WithError(err).Warn("failed to check benchmark credentials")
		return benchmark.AvailableSoon
	}
	state := benchmark.Unavailable
	for _, candidate := range trace.Candidates {
		credential, ok := h.authManager.GetByID(candidate.ID)
		if !ok || !policy.Allows(credential.SchedulingProvider(), candidate.ID) {
			continue
		}
		wait := time.Until(time.UnixMilli(candidate.UntilMs))
		switch {
		case candidate.Gate == "":
			return benchmark.Available
		case candidate.Gate == routing.GateLoadLimit, candidate.UntilMs > 0 && wait < benchmarkShortWait:
			state = benchmark.AvailableSoon
		}
	}
	return state
}

// benchmarkUsage totals what CPA recorded for one benchmark session, or for the
// whole period without one.
func (h *Handler) benchmarkUsage(ctx context.Context, sessionID string, start, end time.Time) (benchmark.Usage, error) {
	service, err := h.analyticsServiceForRead()
	if err != nil {
		return benchmark.Usage{}, err
	}
	query := model.Query{SchemaVersion: model.APISchemaVersion, Operation: model.OperationEvents, Start: start.UTC(), End: end.UTC(),
		TimeZone: "UTC", KeyIDs: []string{config.APIKeyID(config.BenchmarkAPIKey)}, PageSize: model.MaxPageSize}
	if sessionID != "" {
		filter, errFilter := json.Marshal([]string{sessionID})
		if errFilter != nil {
			return benchmark.Usage{}, errFilter
		}
		query.Filters = map[string]json.RawMessage{"session_id": filter}
	}
	var usage benchmark.Usage
	var cost int64
	priced := false
	var last time.Time
	for {
		page, errPage := service.Reader().Events(ctx, query)
		if errPage != nil {
			return benchmark.Usage{}, errPage
		}
		for index := range page.Events {
			event := &page.Events[index]
			usage.Requests++
			usage.InputTokens += event.Tokens.Input
			usage.CachedTokens += event.Tokens.Cached
			usage.OutputTokens += event.Tokens.Output
			usage.ReasoningTokens += event.Tokens.Reasoning
			usage.TotalTokens += event.Tokens.Total
			if !event.Succeeded {
				usage.FailedRequests++
			}
			if !slices.Contains(usage.Models, event.Model) {
				usage.Models = append(usage.Models, event.Model)
			}
			if event.CredentialID != nil && !slices.Contains(usage.CredentialIDs, *event.CredentialID) {
				usage.CredentialIDs = append(usage.CredentialIDs, *event.CredentialID)
			}
			if event.KnownCost != nil {
				cost += int64(*event.KnownCost)
				priced = true
			}
			if !event.RequestedAt.Before(last) {
				last = event.RequestedAt
				usage.LastRequestFailed = !event.Succeeded
			}
		}
		if page.Meta.NextCursor == "" {
			break
		}
		query.Cursor = page.Meta.NextCursor
	}
	if priced {
		usage.CostNanoUSD = &cost
	}
	return usage, nil
}

func writeBenchmarkError(c *gin.Context, err error) {
	message := err.Error()
	switch {
	case errors.Is(err, benchmark.ErrInvalid):
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid_request", "message": strings.TrimPrefix(message, benchmark.ErrInvalid.Error()+": ")})
	case errors.Is(err, benchmark.ErrConflict):
		c.JSON(http.StatusConflict, gin.H{"error": "conflict", "message": strings.TrimPrefix(message, benchmark.ErrConflict.Error()+": ")})
	default:
		log.WithError(err).Error("benchmark request failed")
		c.JSON(http.StatusInternalServerError, gin.H{"error": "internal_error", "message": "benchmark request failed"})
	}
}

func (h *Handler) requireBenchmarks(c *gin.Context) *benchmark.Service {
	setAnalyticsNoStore(c)
	service := h.benchmarkService()
	if service == nil {
		c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "benchmarks_unavailable"})
	}
	return service
}

func decodeBenchmarkBody(c *gin.Context, target any) bool {
	data, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, benchmarkMaxBodyBytes))
	if err == nil {
		err = json.Unmarshal(data, target)
	}
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid_request", "message": "invalid JSON body"})
		return false
	}
	return true
}

type benchmarkStatusResponse struct {
	benchmark.Status
	Key benchmarkKeyInfo `json:"key"`
}

type benchmarkKeyInfo struct {
	ID    string `json:"id"`
	Label string `json:"label"`
	// Present is false until CPA adds the entry, or after an operator deletes it.
	Present bool `json:"present"`
	// Active is true while a set holds a working temporary value.
	Active bool `json:"active"`
}

func (h *Handler) writeBenchmarkStatus(c *gin.Context, service *benchmark.Service) {
	status := service.Status()
	key := benchmarkKeyInfo{ID: config.APIKeyID(config.BenchmarkAPIKey), Active: status.KeyActive}
	h.mu.Lock()
	if h.cfg != nil {
		for _, entry := range h.cfg.APIKeys {
			if strings.TrimSpace(entry.Key) == config.BenchmarkAPIKey {
				key.Present, key.Label = true, entry.Label
			}
		}
	}
	h.mu.Unlock()
	c.JSON(http.StatusOK, benchmarkStatusResponse{Status: status, Key: key})
}

// GetBenchmarks returns settings, progress, runner and key state.
func (h *Handler) GetBenchmarks(c *gin.Context) {
	if service := h.requireBenchmarks(c); service != nil {
		h.writeBenchmarkStatus(c, service)
	}
}

// GetBenchmarkResults returns every set's scores and the public scores.
func (h *Handler) GetBenchmarkResults(c *gin.Context) {
	if service := h.requireBenchmarks(c); service != nil {
		c.JSON(http.StatusOK, service.Results())
	}
}

type benchmarkModelOption struct {
	Model     string            `json:"model"`
	Harness   benchmark.Harness `json:"harness"`
	Providers []string          `json:"providers"`
}

// GetBenchmarkModels lists the models CPA can serve now and who serves them.
func (h *Handler) GetBenchmarkModels(c *gin.Context) {
	if h.requireBenchmarks(c) == nil {
		return
	}
	models := registry.GetGlobalRegistry()
	options := make([]benchmarkModelOption, 0)
	for _, info := range models.GetAvailableModelInfos() {
		if info == nil || info.ID == "" {
			continue
		}
		providers := models.GetModelProviders(info.ID)
		slices.Sort(providers)
		options = append(options, benchmarkModelOption{Model: info.ID, Harness: benchmark.HarnessForModel(info.ID), Providers: providers})
	}
	slices.SortFunc(options, func(a, b benchmarkModelOption) int { return strings.Compare(a.Model, b.Model) })
	c.JSON(http.StatusOK, gin.H{"models": options, "efforts": benchmark.Efforts})
}

// GetBenchmarkLogs returns one row per task try, newest first.
func (h *Handler) GetBenchmarkLogs(c *gin.Context) {
	service := h.requireBenchmarks(c)
	if service == nil {
		return
	}
	page, errPage := strconv.Atoi(c.DefaultQuery("page", "1"))
	pageSize, errSize := strconv.Atoi(c.DefaultQuery("page_size", "50"))
	if errPage != nil || errSize != nil || page < 1 || pageSize < 1 || pageSize > 200 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid_request", "message": "invalid page or page_size"})
		return
	}
	c.JSON(http.StatusOK, service.Logs(benchmark.LogQuery{SetID: c.Query("set_id"), TargetID: c.Query("target_id"),
		Result: c.Query("result"), Page: page, PageSize: pageSize}))
}

func (h *Handler) PutBenchmarkSettings(c *gin.Context) {
	service := h.requireBenchmarks(c)
	if service == nil {
		return
	}
	var settings benchmark.Settings
	if !decodeBenchmarkBody(c, &settings) {
		return
	}
	h.finishBenchmarkAction(c, service, service.UpdateSettings(settings))
}

// RunBenchmarks starts a set now. Without target_ids it covers every model.
func (h *Handler) RunBenchmarks(c *gin.Context) {
	service := h.requireBenchmarks(c)
	if service == nil {
		return
	}
	var request struct {
		TargetIDs []string `json:"target_ids"`
	}
	if !decodeBenchmarkBody(c, &request) {
		return
	}
	h.finishBenchmarkAction(c, service, service.Start(request.TargetIDs))
}

func (h *Handler) PauseBenchmarks(c *gin.Context) {
	if service := h.requireBenchmarks(c); service != nil {
		h.finishBenchmarkAction(c, service, service.SetPaused(true))
	}
}

func (h *Handler) ResumeBenchmarks(c *gin.Context) {
	if service := h.requireBenchmarks(c); service != nil {
		h.finishBenchmarkAction(c, service, service.SetPaused(false))
	}
}

func (h *Handler) CancelBenchmarks(c *gin.Context) {
	service := h.requireBenchmarks(c)
	if service == nil {
		return
	}
	var request struct {
		SetID string `json:"set_id"`
	}
	if !decodeBenchmarkBody(c, &request) {
		return
	}
	h.finishBenchmarkAction(c, service, service.Cancel(request.SetID))
}

func (h *Handler) finishBenchmarkAction(c *gin.Context, service *benchmark.Service, err error) {
	if err != nil {
		writeBenchmarkError(c, err)
		return
	}
	h.writeBenchmarkStatus(c, service)
}

// CreateBenchmarkRunnerToken replaces the runner token. The value is shown once.
func (h *Handler) CreateBenchmarkRunnerToken(c *gin.Context) {
	service := h.requireBenchmarks(c)
	if service == nil {
		return
	}
	token, err := service.CreateRunnerToken()
	if err != nil {
		writeBenchmarkError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"token": token})
}

// BenchmarkRunnerMiddleware accepts only the paired runner's token.
func (h *Handler) BenchmarkRunnerMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		service := h.requireBenchmarks(c)
		if service == nil {
			return
		}
		scheme, token, _ := strings.Cut(c.GetHeader("Authorization"), " ")
		if !strings.EqualFold(scheme, "bearer") || service.AuthenticateRunner(strings.TrimSpace(token)) != nil {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "invalid_runner_token"})
			return
		}
		c.Next()
	}
}

// PollBenchmarkRunner is called every few seconds, so it stays out of the access log.
func (h *Handler) PollBenchmarkRunner(c *gin.Context) {
	logging.SkipGinRequestLogging(c)
	service := h.requireBenchmarks(c)
	if service == nil {
		return
	}
	var request benchmark.PollRequest
	if !decodeBenchmarkBody(c, &request) {
		return
	}
	response, err := service.Poll(c.Request.Context(), request)
	if err != nil {
		writeBenchmarkError(c, err)
		return
	}
	c.JSON(http.StatusOK, response)
}

func (h *Handler) ReportBenchmarkRunner(c *gin.Context) {
	service := h.requireBenchmarks(c)
	if service == nil {
		return
	}
	var report benchmark.Report
	if !decodeBenchmarkBody(c, &report) {
		return
	}
	if err := service.Report(report); err != nil {
		writeBenchmarkError(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}
