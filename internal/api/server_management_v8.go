package api

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/api/handlers/management"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/api/handlers/managementv8"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// registerManagementV8Routes defines the v8 contract independently of v0.
// Configuration paths mirror the v8 YAML tree; operational routes use its groups.
func (s *Server) registerManagementV8Routes() {
	const prefix = "/v8/management"
	s.engine.GET(prefix+"/oauth/callback", s.managementAvailabilityMiddleware(), s.mgmt.GetOAuthCallbackV8)
	s.engine.POST(prefix+"/oauth/callback", s.managementAvailabilityMiddleware(), s.mgmt.PostOAuthCallbackV8)

	// The benchmark runner has its own token and cannot reach management routes.
	runner := s.engine.Group("/v8/benchmark-runner")
	runner.Use(s.managementAvailabilityMiddleware(), s.mgmt.BenchmarkRunnerMiddleware())
	runner.POST("/poll", s.mgmt.PollBenchmarkRunner)
	runner.POST("/report", s.mgmt.ReportBenchmarkRunner)
	runner.POST("/logs", s.mgmt.UploadBenchmarkRunnerLogs)

	v8 := s.engine.Group(prefix)
	v8.Use(s.managementAvailabilityMiddleware(), s.mgmt.Middleware(), func(c *gin.Context) {
		c.Set(management.ConfigV8ContextKey, true)
	})
	v8.GET("/live-requests", s.mgmt.GetLiveRequests)
	v8.GET("/live-requests/stream", s.mgmt.StreamLiveRequests)
	v8.GET("/overview", s.mgmt.GetManagementOverview)
	v8.GET("/session", s.mgmt.GetManagementSession)
	v8.GET("/management-keys", s.mgmt.ListManagementKeys)
	v8.POST("/management-keys", s.mgmt.CreateManagementKey)
	v8.PATCH("/management-keys/:id", s.mgmt.PatchManagementKey)
	v8.DELETE("/management-keys/:id", s.mgmt.DeleteManagementKey)
	v8.GET("/config", s.mgmt.ConfigV8)
	v8.PUT("/config", s.mgmt.ConfigV8)
	v8.PATCH("/config", s.mgmt.ConfigV8)
	v8.GET("/config.yaml", s.mgmt.ConfigV8)
	v8.PUT("/config.yaml", s.mgmt.ConfigV8)
	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		v8.Handle(method, "/config/*path", s.mgmt.ConfigV8)
	}

	// These fork capabilities are part of the v8 management contract. Keep the
	// public analytics viewer on /v0/analytics/viewer; only its management APIs
	// live under this authenticated v8 group.
	v8.GET("/capabilities", s.mgmt.GetCapabilities)
	v8.GET("/storage", s.mgmt.GetStorageUsage)
	if s.clickHouse.handle != nil && s.clickHouse.handle.Configured() {
		v8.POST("/telemetry/query", s.mgmt.PostTelemetryQuery)
		v8.GET("/telemetry/schema", s.mgmt.GetTelemetrySchema)
	}
	analytics := v8.Group("/analytics")
	analytics.Use(analyticsRecoveryMiddleware(), rejectAnalyticsKeyIdentityInURL(), s.mgmt.AnalyticsRateLimitMiddleware())
	analytics.GET("/health", s.mgmt.GetAnalyticsHealth)
	analytics.GET("/summary", s.mgmt.GetAnalyticsSummary)
	analytics.GET("/timeseries", s.mgmt.GetAnalyticsTimeseries)
	analytics.GET("/request-health", s.mgmt.GetAnalyticsRequestHealth)
	analytics.GET("/dimensions", s.mgmt.GetAnalyticsDimensions)
	analytics.GET("/events", s.mgmt.GetAnalyticsEvents)
	analytics.GET("/events/:attempt_id", s.mgmt.GetAnalyticsEvent)
	analytics.GET("/attempts/:attempt_id", s.mgmt.GetAnalyticsEvent)
	analytics.GET("/attempts/:attempt_id/headers", s.mgmt.GetAnalyticsHeaders)
	analytics.GET("/pricing", s.mgmt.GetAnalyticsPricing)
	analytics.GET("/pricing/catalog-providers", s.mgmt.GetAnalyticsPricingCatalogProviders)
	analytics.PUT("/pricing", s.mgmt.PutAnalyticsPricing)
	analytics.POST("/pricing/reprice", s.mgmt.PostAnalyticsReprice)
	analytics.GET("/pricing/reprice/jobs", s.mgmt.ListAnalyticsRepriceJobs)
	analytics.GET("/pricing/reprice/jobs/:job_id", s.mgmt.GetAnalyticsRepriceJob)
	analytics.GET("/providers", s.mgmt.GetAnalyticsProviders)
	analytics.GET("/quotas", s.mgmt.GetAnalyticsQuotas)
	analytics.GET("/quota-history", s.mgmt.GetQuotaHistory)
	analytics.POST("/quota-history", s.mgmt.PostQuotaHistory)
	analytics.GET("/keys", s.mgmt.GetAnalyticsKeys)
	analytics.GET("/leaderboard", s.mgmt.GetAnalyticsLeaderboard)
	analytics.POST("/query", s.mgmt.PostAnalyticsQuery)
	analytics.GET("/query", s.mgmt.GetAnalyticsQuery)
	analytics.POST("/exports", s.mgmt.CreateAnalyticsExport)
	analytics.POST("/backups", s.mgmt.CreateAnalyticsBackup)
	analytics.POST("/backups/:id/restore", s.mgmt.RestoreAnalyticsBackup)
	analytics.POST("/imports/cpauk", s.mgmt.ImportCPAUKAnalytics)
	analytics.POST("/imports/:batch_id/rollback", s.mgmt.RollbackAnalyticsImport)
	analytics.POST("/purges/key", s.mgmt.PurgeAnalyticsKey)
	analytics.POST("/repairs", s.mgmt.RepairAnalytics)
	analytics.GET("/jobs", s.mgmt.ListAnalyticsJobs)
	analytics.GET("/jobs/:job_id", s.mgmt.GetAnalyticsJob)
	analytics.DELETE("/jobs/:job_id", s.mgmt.CancelAnalyticsJob)
	analytics.GET("/timeline", s.mgmt.GetTimeline)
	analytics.GET("/timeline/index", s.mgmt.GetTimelineIndex)
	analytics.GET("/timeline/events/:id", s.mgmt.GetTimelineEvent)
	analytics.POST("/timeline/events", s.mgmt.PostTimelineEvent)
	analytics.PUT("/timeline/events/:id", s.mgmt.PutTimelineEvent)
	analytics.DELETE("/timeline/events/:id", s.mgmt.DeleteTimelineEvent)
	analytics.GET("/benchmarks", s.mgmt.GetBenchmarks)
	analytics.GET("/benchmarks/results", s.mgmt.GetBenchmarkResults)
	analytics.GET("/benchmarks/models", s.mgmt.GetBenchmarkModels)
	analytics.GET("/benchmarks/logs", s.mgmt.GetBenchmarkLogs)
	analytics.GET("/benchmarks/logs/telemetry", s.mgmt.GetBenchmarkTelemetry)
	analytics.GET("/benchmarks/stream", s.mgmt.StreamBenchmarks)
	analytics.PUT("/benchmarks/settings", s.mgmt.PutBenchmarkSettings)
	analytics.POST("/benchmarks/run", s.mgmt.RunBenchmarks)
	analytics.POST("/benchmarks/pause", s.mgmt.PauseBenchmarks)
	analytics.POST("/benchmarks/resume", s.mgmt.ResumeBenchmarks)
	analytics.POST("/benchmarks/cancel", s.mgmt.CancelBenchmarks)
	analytics.POST("/benchmarks/runner-token", s.mgmt.CreateBenchmarkRunnerToken)
	analytics.POST("/benchmarks/runner-update", s.mgmt.RetryBenchmarkRunnerUpdate)
	analytics.POST("/viewers", s.mgmt.CreateAnalyticsViewer)
	analytics.GET("/viewers", s.mgmt.ListAnalyticsViewers)
	analytics.DELETE("/viewers/:id", s.mgmt.DeleteAnalyticsViewer)

	v8.GET("/api-keys", s.mgmt.GetAPIKeys)
	v8.PUT("/api-keys", s.mgmt.PutAPIKeys)
	v8.PATCH("/api-keys", s.mgmt.PatchAPIKeys)
	v8.DELETE("/api-keys", s.mgmt.DeleteAPIKeys)
	v8.GET("/api-key-limits", s.mgmt.GetAPIKeyLimits)
	v8.POST("/api-key-limits/reset", s.mgmt.ResetAPIKeyLimits)

	v8.GET("/server/server-id", s.mgmt.GetServerID)
	v8.GET("/server/latest-version", s.mgmt.GetLatestVersion)
	v8.POST("/requests/api-call", s.mgmt.APICall)
	v8.POST("/routing/cooldown/reset", s.mgmt.ResetQuota)
	mgmtV8 := s.mgmtV8
	if mgmtV8 == nil {
		var authMgr *coreauth.Manager
		if s.handlers != nil {
			authMgr = s.handlers.AuthManager
		}
		mgmtV8 = managementv8.NewHandler(authMgr)
	}
	v8.DELETE("/routing/session-affinity", mgmtV8.DeleteSessionAffinity)
	v8.GET("/routing/model-definitions/:channel", s.mgmt.GetStaticModelDefinitions)
	v8.GET("/routing/credentials", s.mgmt.GetRoutingCredentials)
	v8.GET("/models/inventory", s.mgmt.GetModelsInventory)
	v8.POST("/routing/dry-run", s.mgmt.PostRoutingDryRun)
	v8.POST("/claude-reference/capture", s.mgmt.CaptureClaudeReference)
	v8.POST("/antigravity-reference/capture", s.mgmt.CaptureAntigravityReference)
	v8.POST("/routing/model-definitions/refresh", s.mgmt.RefreshModelDefinitions)
	v8.POST("/models/refresh", s.mgmt.RefreshModelDefinitions)

	v8.GET("/observability/logs", s.mgmt.GetLogs)
	v8.DELETE("/observability/logs", s.mgmt.DeleteLogs)
	v8.GET("/observability/logs/errors", s.mgmt.GetRequestErrorLogs)
	v8.GET("/observability/logs/errors/:name", s.mgmt.DownloadRequestErrorLog)
	v8.GET("/observability/logs/requests/:id", s.mgmt.GetRequestLogByID)
	v8.GET("/observability/usage/api-keys", s.mgmt.GetAPIKeyUsage)
	v8.GET("/observability/usage/queue", s.mgmt.GetUsageQueue)
	v8.GET("/observability/requests/in-flight", s.mgmt.GetInFlightRequests)

	v8.GET("/credentials", s.mgmt.ListAuthFiles)
	v8.POST("/credentials", s.mgmt.UploadAuthFileV8)
	v8.DELETE("/credentials", s.mgmt.DeleteAuthFileV8)
	v8.GET("/credentials/models", s.mgmt.GetAuthFileModels)
	v8.GET("/credentials/download", s.mgmt.DownloadAuthFile)
	v8.PATCH("/credentials/status", s.mgmt.PatchAuthFileStatus)
	v8.PATCH("/credentials/fields", s.mgmt.PatchAuthFileFields)
	v8.POST("/credentials/refresh", s.mgmt.RefreshAuthFiles)
	v8.POST("/credentials/verify", s.mgmt.VerifyAuthFileV8)
	v8.POST("/oauth/import", s.mgmt.ImportOAuthV8)
	v8.GET("/oauth/auth-url", s.mgmt.StartOAuthV8)
	v8.POST("/oauth/auth-url", s.mgmt.StartOAuthV8)
	v8.POST("/oauth/siwc/bind", s.mgmt.StartSIWCBind)
	v8.GET("/oauth/siwc/status", s.mgmt.GetSIWCStatus)
	v8.GET("/credentials/siwc/status", s.mgmt.GetSIWCStatus)
	v8.GET("/oauth/status", s.mgmt.GetAuthStatus)
	v8.DELETE("/oauth/session", s.mgmt.CancelAuthSession)
	v8.POST("/oauth/opendesign/confirm", s.mgmt.ConfirmOpenDesignWorkspaces)

	v8.GET("/plugins", s.mgmt.ListPlugins)
	v8.DELETE("/plugins/:id", s.mgmt.DeletePlugin)
	v8.GET("/plugins/store", s.mgmt.ListPluginStore)
	v8.POST("/plugins/store/:id/install", s.mgmt.InstallPluginFromStore)
	v8.GET("/plugins/:id/quota", s.mgmt.GetPluginQuota)
	v8.POST("/plugins/:id/quota", s.mgmt.FetchPluginQuota)
	v8.DELETE("/plugins/:id/quota", s.mgmt.ResetPluginQuota)
	for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodHead} {
		v8.Handle(method, "/plugin-routes/:id/*subpath", s.mgmt.InvokePluginManagementRoute)
	}
}
