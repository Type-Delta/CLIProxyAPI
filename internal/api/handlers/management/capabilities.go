package management

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/model"
)

type managementCapabilities struct {
	ManagementAPIVersion int                   `json:"management_api_version"`
	Analytics            analyticsCapabilities `json:"analytics"`
	APIKeys              apiKeyCapabilities    `json:"api_keys"`
}

type analyticsCapabilities struct {
	model.Capabilities
	TimelineV1 bool `json:"timeline_v1"`
}

type apiKeyCapabilities struct {
	StructuredEntries bool `json:"structured_entries"`
	RevisionedWrites  bool `json:"revisioned_writes"`
	KeyIDV1           bool `json:"key_id_v1"`
}

func (h *Handler) GetCapabilities(c *gin.Context) {
	capabilities := model.Capabilities{
		APISchemaVersions: []int{model.APISchemaVersion}, EventSchemaVersion: model.EventSchemaVersion,
		Supported: true, State: model.StateDisabled, StorageDriver: "clickhouse", StorageScope: "instance",
		KeyIDAlgorithm: model.KeyIDAlgorithm, StructuredKeys: true, SharedEnforcement: false,
		ManagementQueryV1: true, ViewerV1: true,
	}
	if service := h.analyticsService(); service != nil {
		capabilities = service.Capabilities()
	}
	h.mu.Lock()
	capabilities.ViewerV1 = h.analyticsViewerAvailable
	capabilities.BenchmarksV1 = h.benchmarks != nil
	timelineAvailable := h.timeline != nil
	h.mu.Unlock()
	setAnalyticsNoStore(c)
	c.JSON(http.StatusOK, managementCapabilities{
		ManagementAPIVersion: 1,
		Analytics:            analyticsCapabilities{Capabilities: capabilities, TimelineV1: timelineAvailable},
		APIKeys: apiKeyCapabilities{
			StructuredEntries: true, RevisionedWrites: true, KeyIDV1: true,
		},
	})
}

func (h *Handler) GetAnalyticsHealth(c *gin.Context) {
	service := h.analyticsService()
	if service == nil {
		service = cpauk.NewUnavailable("not_initialized", cpauk.DefaultConfig())
	}
	setAnalyticsNoStore(c)
	c.JSON(http.StatusOK, service.Health())
}
