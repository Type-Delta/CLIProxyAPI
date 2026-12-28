package management

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/model"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/timeline"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

func (h *Handler) EnableTimeline(path, version, configHash string) (*timeline.Service, error) {
	service, err := timeline.New(timeline.Options{
		Path: path, Version: version, ConfigHash: configHash, Sources: h.timelineSources(),
		Enabled: func() bool {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.cfg != nil && h.cfg.Analytics.Enabled
		},
		StoreCredentialID: func() bool {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.cfg != nil && h.cfg.Analytics.Privacy.StoreCredentialID
		},
		Credentials: h.timelineCredentials,
		StorageAvailable: func() bool {
			analytics := h.analyticsService()
			if analytics == nil {
				return false
			}
			capabilities := analytics.Capabilities()
			return capabilities.Available && analytics.Health().State != model.StateCircuitOpen
		},
	})
	if err != nil {
		return nil, err
	}
	h.registerTimelineRecorders(service)
	h.mu.Lock()
	h.timeline = service
	h.mu.Unlock()
	return service, nil
}

func (h *Handler) timelineSources() []timeline.Source {
	sources := []timeline.Source{timeline.NewPublishedSource()}
	if service := h.benchmarkService(); service != nil {
		sources = append(sources, timeline.NewBenchmarkSource(service))
	}
	return sources
}

func (h *Handler) registerTimelineRecorders(service *timeline.Service) {
	analytics := h.analyticsService()
	incidents, _ := analytics.(timeline.IncidentReader)
	incidentRecorder := timeline.NewIncidentRecorder(service.Journal(), incidents, nil)
	service.AddRecorder("incidents", 5*time.Minute, incidentRecorder.Run, incidentRecorder.Coverage)
	models, _ := analytics.(timeline.ModelReleaseReader)
	marketRecorder := timeline.NewMarketRecorder(service.Journal(), models, nil)
	service.AddRecorder("market", 10*time.Minute, marketRecorder.Run, marketRecorder.Coverage)
}

func (h *Handler) timelineCredentials() []timeline.Credential {
	h.mu.Lock()
	manager := h.authManager
	h.mu.Unlock()
	if manager == nil || manager.HomeEnabled() {
		return nil
	}
	identities, _ := h.analyticsService().(interface {
		CredentialID(provider, authIndex, authID string) (*string, error)
	})
	auths := manager.List()
	result := make([]timeline.Credential, 0, len(auths))
	for _, auth := range auths {
		if auth == nil || auth.AuthSourceKind() == coreauth.AuthSourceMemory {
			continue
		}
		credential := timeline.Credential{
			Key: auth.ID, Provider: auth.SchedulingProvider(), Disabled: auth.Disabled, Label: credentialDisplayName(auth),
		}
		if identities != nil {
			if id, err := identities.CredentialID(auth.Provider, auth.Index, auth.ID); err == nil && id != nil {
				credential.ID = *id
			}
		}
		result = append(result, credential)
	}
	return result
}

func (h *Handler) requireTimeline(c *gin.Context) *timeline.Service {
	h.mu.Lock()
	service := h.timeline
	enabled := h.cfg != nil && h.cfg.Analytics.Enabled
	h.mu.Unlock()
	if !enabled {
		writeAnalyticsError(c, cpauk.ErrDisabled)
		return nil
	}
	if service == nil {
		writeAnalyticsError(c, cpauk.ErrUnavailable)
		return nil
	}
	return service
}

func (h *Handler) GetTimeline(c *gin.Context)      { h.getTimelineList(c, false) }
func (h *Handler) GetTimelineIndex(c *gin.Context) { h.getTimelineList(c, true) }

func (h *Handler) getTimelineList(c *gin.Context, index bool) {
	service := h.requireTimeline(c)
	if service == nil {
		return
	}
	raw, err := parseTimelineQuery(c, index)
	if err != nil {
		writeTimelineError(c, err)
		return
	}
	ctx := c.Request.Context()
	var result any
	if index {
		result = service.Index(ctx, raw)
	} else {
		result = service.List(ctx, raw)
	}
	data, err := json.Marshal(result)
	if err != nil {
		writeTimelineError(c, err)
		return
	}
	etag := fmt.Sprintf("\"%x\"", sha256.Sum256(data))
	c.Header("ETag", "W/"+etag)
	c.Writer.Header().Add("Vary", "Accept-Encoding")
	c.Header("Cache-Control", "private, no-cache")
	if analyticsETagMatches(strings.Join(c.Request.Header.Values("If-None-Match"), ","), etag) {
		c.Status(http.StatusNotModified)
		return
	}
	c.Data(http.StatusOK, "application/json; charset=utf-8", data)
}

func (h *Handler) GetTimelineEvent(c *gin.Context) {
	service := h.requireTimeline(c)
	if service == nil {
		return
	}
	event, exists := service.Event(c.Request.Context(), c.Param("id"))
	if !exists {
		writeTimelineError(c, timeline.ErrNotFound)
		return
	}
	if timelineHideCredentials(c) {
		event.Subject.CredentialID, event.Subject.CredentialLabel = "", ""
	}
	setAnalyticsNoStore(c)
	c.JSON(http.StatusOK, event)
}

func (h *Handler) PostTimelineEvent(c *gin.Context) { h.saveTimelineEvent(c, "", http.StatusCreated) }

func (h *Handler) PutTimelineEvent(c *gin.Context) {
	h.saveTimelineEvent(c, c.Param("id"), http.StatusOK)
}

func (h *Handler) saveTimelineEvent(c *gin.Context, id string, status int) {
	service := h.requireTimeline(c)
	if service == nil {
		return
	}
	body := http.MaxBytesReader(c.Writer, c.Request.Body, 1<<20)
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()
	var input timeline.ManualEvent
	if err := decoder.Decode(&input); err != nil || requireAnalyticsJSONEOF(decoder) != nil {
		writeTimelineError(c, timeline.ErrValidation)
		return
	}
	event, err := service.SaveManual(c.Request.Context(), id, input)
	if err != nil {
		writeTimelineError(c, err)
		return
	}
	setAnalyticsNoStore(c)
	c.JSON(status, event)
}

func (h *Handler) DeleteTimelineEvent(c *gin.Context) {
	service := h.requireTimeline(c)
	if service == nil {
		return
	}
	if err := service.DeleteManual(c.Request.Context(), c.Param("id")); err != nil {
		writeTimelineError(c, err)
		return
	}
	setAnalyticsNoStore(c)
	c.Status(http.StatusNoContent)
}

func writeTimelineError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, timeline.ErrDisabled):
		writeAnalyticsError(c, cpauk.ErrDisabled)
	case errors.Is(err, timeline.ErrValidation):
		writeAnalyticsInvalid(c, nil)
	case errors.Is(err, timeline.ErrNotFound):
		writeAnalyticsEnvelope(c, http.StatusNotFound, model.ErrorAnalyticsInvalidQuery, err.Error())
	case errors.Is(err, timeline.ErrConflict), errors.Is(err, timeline.ErrManualLimit):
		writeAnalyticsEnvelope(c, http.StatusConflict, model.ErrorAnalyticsInvalidQuery, err.Error())
	default:
		log.WithError(err).Warn("timeline request failed")
		writeAnalyticsError(c, cpauk.ErrInternal)
	}
}

func timelineHideCredentials(c *gin.Context) bool {
	return c.GetString(managementScopeContextKey) == config.ManagementScopeReadOnly
}

func parseTimelineQuery(c *gin.Context, index bool) (timeline.Query, error) {
	values, err := url.ParseQuery(c.Request.URL.RawQuery)
	if err != nil {
		return timeline.Query{}, timeline.ErrValidation
	}
	query, err := timeline.ParseQuery(values, index)
	if err != nil {
		return timeline.Query{}, timeline.ErrValidation
	}
	query.HideCredentialIdentity = timelineHideCredentials(c)
	return query, nil
}
