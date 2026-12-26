package management

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/model"
)

type requestHealthTestReader struct {
	analyticsHandlerReader
	requests []model.Query
}

func (r *requestHealthTestReader) RequestHealth(_ context.Context, q model.Query) (model.RequestHealth, error) {
	r.requests = append(r.requests, q)
	return model.RequestHealth{Grain: q.Grain, Series: []model.RequestHealthSeries{}}, nil
}

type requestHealthTestService struct {
	*analyticsHandlerService
	health *requestHealthTestReader
}

func (s requestHealthTestService) Reader() cpauk.Reader { return s.health }

func TestRequestHealthTransportsAndCacheOptions(t *testing.T) {
	gin.SetMode(gin.TestMode)
	health := &requestHealthTestReader{}
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	handler := &Handler{
		analytics: requestHealthTestService{
			analyticsHandlerService: &analyticsHandlerService{state: model.StateReady},
			health:                  health,
		},
		analyticsResponseCache: &analyticsResponseCache{now: func() time.Time { return now }},
	}
	router := gin.New()
	const v8 = "/v8/management/analytics"
	const v0 = "/v0/management/analytics"
	router.GET(v8+"/request-health", handler.GetAnalyticsRequestHealth)
	router.POST(v8+"/query", handler.PostAnalyticsQuery)
	router.POST(v0+"/query", handler.PostAnalyticsQuery)

	const base = `{"schema_version":1,"operation":"request_health","start":"2026-12-01T00:00:00Z","end":"2026-12-01T12:00:00Z","time_zone":"UTC","grain":"hour","models":3,"forecast_hours":0,"filters":{"error_class":"provider"}}`
	const url = v8 + "/request-health?start=2026-12-01T00:00:00Z&end=2026-12-01T12:00:00Z&time_zone=UTC&grain=hour&models=3&forecast_hours=0&error_class=provider"
	test := func(method, target, body string, status int) {
		t.Helper()
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest(method, target, strings.NewReader(body)))
		if response.Code != status {
			t.Fatalf("%s %s = %d, want %d: %s", method, target, response.Code, status, response.Body.String())
		}
	}
	test(http.MethodGet, url, "", http.StatusOK)
	test(http.MethodPost, v8+"/query", base, http.StatusOK)
	if len(health.requests) != 1 {
		t.Fatalf("equivalent GET and POST should share one snapshot, got %d reads", len(health.requests))
	}
	test(http.MethodPost, v8+"/query", strings.Replace(base, `"forecast_hours":0`, `"forecast_hours":12`, 1), http.StatusOK)
	if len(health.requests) != 2 || *health.requests[0].ForecastHours != 0 || *health.requests[1].ForecastHours != 12 {
		t.Fatalf("forecast horizon should identify a separate snapshot: %+v", health.requests)
	}
	test(http.MethodPost, v8+"/query", strings.Replace(base, `"models":3`, `"models":0`, 1), http.StatusBadRequest)
	test(http.MethodGet, url+"&grain=day", "", http.StatusBadRequest)
	test(http.MethodGet, strings.Replace(url, "forecast_hours=0", "forecast_hours=25", 1), "", http.StatusBadRequest)
	test(http.MethodPost, v0+"/query", base, http.StatusBadRequest)
	test(http.MethodGet, v0+"/request-health", "", http.StatusNotFound)
}
