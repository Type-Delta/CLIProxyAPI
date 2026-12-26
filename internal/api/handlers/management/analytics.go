package management

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/aggregate"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/backend"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/maintenance"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/model"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
)

func (h *Handler) GetAnalyticsSummary(c *gin.Context) {
	h.runAnalyticsGET(c, model.OperationSummary)
}

func (h *Handler) GetAnalyticsTimeseries(c *gin.Context) {
	h.runAnalyticsGET(c, model.OperationTimeseries)
}

func (h *Handler) GetAnalyticsRequestHealth(c *gin.Context) {
	h.runAnalyticsGET(c, model.OperationRequestHealth)
}

func (h *Handler) GetAnalyticsDimensions(c *gin.Context) {
	h.runAnalyticsGET(c, model.OperationDimensions)
}

func (h *Handler) GetAnalyticsEvents(c *gin.Context) {
	h.runAnalyticsGET(c, model.OperationEvents)
}

func (h *Handler) GetAnalyticsLeaderboard(c *gin.Context) {
	h.runAnalyticsGET(c, model.OperationLeaderboard)
}

func (h *Handler) PostAnalyticsQuery(c *gin.Context) {
	data, err := readBoundedBody(c, model.MaxQueryBodyBytes)
	if err != nil {
		writeAnalyticsInvalid(c, err)
		return
	}
	h.postAnalyticsQueryData(c, data)
}

func (h *Handler) postAnalyticsQueryData(c *gin.Context, data []byte) {
	query, err := parseAnalyticsBodyQuery(data)
	if err != nil {
		writeAnalyticsInvalid(c, err)
		return
	}
	selection := query
	v8 := strings.HasPrefix(c.Request.URL.Path, "/v8/management/analytics/")
	if query.Operation == model.OperationRequestHealth && !v8 {
		writeAnalyticsInvalid(c, fmt.Errorf("request_health requires v8 management"))
		return
	}
	if v8 {
		selection = model.Query{}
		if err := json.Unmarshal(data, &selection); err != nil {
			writeAnalyticsInvalid(c, err)
			return
		}
		if err := selection.Validate(); err != nil {
			writeAnalyticsInvalid(c, err)
			return
		}
	}
	h.executeAnalyticsQuery(c, query, selection)
}

func (h *Handler) runAnalyticsGET(c *gin.Context, operation model.Operation) {
	query, err := analyticsGETQuery(c.Request.URL.Query(), operation)
	if err != nil {
		writeAnalyticsInvalid(c, err)
		return
	}
	h.executeAnalyticsQuery(c, query, query)
}

func (h *Handler) readAnalyticsQuery(ctx context.Context, service cpauk.Service, query model.Query) (any, error) {
	var result any
	var err error
	reader := service.Reader()
	switch query.Operation {
	case model.OperationSummary:
		result, err = reader.Summary(ctx, query)
	case model.OperationTimeseries:
		result, err = reader.Timeseries(ctx, query)
	case model.OperationDimensions:
		result, err = reader.Dimensions(ctx, query)
	case model.OperationEvents:
		result, err = reader.Events(ctx, query)
	case model.OperationLeaderboard:
		result, err = reader.Leaderboard(ctx, query)
	case model.OperationRequestHealth:
		health, ok := reader.(cpauk.RequestHealthReader)
		if !ok {
			return nil, cpauk.ErrUnavailable
		}
		result, err = health.RequestHealth(ctx, query)
	case model.OperationModelLeaderboard:
		result, err = reader.ModelLeaderboard(ctx, query)
	case model.OperationActivity:
		v2, ok := reader.(interface {
			Activity(context.Context, model.Query) (model.Activity, error)
		})
		if !ok {
			return nil, cpauk.ErrUnavailable
		}
		result, err = v2.Activity(ctx, query)
	case model.OperationModelCostSeries:
		v2, ok := reader.(interface {
			ModelCostSeries(context.Context, model.Query) (model.ModelCostSeries, error)
		})
		if !ok {
			return nil, cpauk.ErrUnavailable
		}
		result, err = v2.ModelCostSeries(ctx, query)
	case model.OperationAnalysis:
		v2, ok := reader.(interface {
			Analysis(context.Context, model.Query) (model.Analysis, error)
		})
		if !ok {
			return nil, cpauk.ErrUnavailable
		}
		result, err = v2.Analysis(ctx, query)
	default:
		return nil, fmt.Errorf("unsupported operation")
	}
	if err != nil {
		return nil, err
	}
	if query.Operation == model.OperationDimensions && query.Dimension == "credential" {
		if page, ok := result.(model.DimensionPage); ok {
			ids := make([]string, 0, len(page.Rows))
			for _, row := range page.Rows {
				ids = append(ids, row.Value)
			}
			displays := h.analyticsCredentialDisplays(service, "", ids)
			for index := range page.Rows {
				display := displays[page.Rows[index].Value]
				page.Rows[index].CredentialLabel = display.label
				page.Rows[index].CredentialFilename = display.filename
			}
			result = page
		}
	}
	return analyticsResultWithRange(result, query), nil
}

func analyticsResultWithRange(result any, query model.Query) any {
	resolved := model.Range{Start: query.Start.UTC(), End: query.End.UTC(), TimeZone: query.TimeZone}
	switch value := result.(type) {
	case model.Summary:
		value.Meta.Range = resolved
		return value
	case model.Timeseries:
		value.Meta.Range = resolved
		return value
	case model.DimensionPage:
		value.Meta.Range = resolved
		return value
	case model.EventPage:
		value.Meta.Range = resolved
		return value
	case model.LeaderboardPage:
		value.Meta.Range = resolved
		return value
	case model.Activity:
		value.Meta.Range = resolved
		return value
	case model.ModelCostSeries:
		value.Meta.Range = resolved
		return value
	case model.Analysis:
		value.Meta.Range = resolved
		return value
	case model.RequestHealth:
		value.Meta.Range = resolved
		value.Start, value.End = resolved.Start, resolved.End
		return value
	case model.ModelLeaderboard:
		value.Start, value.End = resolved.Start, resolved.End
		return value
	default:
		return result
	}
}

func (h *Handler) analyticsService() cpauk.Service {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.analytics
}

func (h *Handler) analyticsServiceForRead() (cpauk.Service, error) {
	service := h.analyticsService()
	if service == nil {
		return nil, cpauk.ErrUnavailable
	}
	capabilities := service.Capabilities()
	if !capabilities.Enabled || capabilities.State == model.StateDisabled {
		return nil, cpauk.ErrDisabled
	}
	return service, nil
}

func analyticsGETQuery(values url.Values, operation model.Operation) (model.Query, error) {
	allowed := map[string]struct{}{
		"start": {}, "end": {}, "time_zone": {}, "cursor": {}, "page_size": {},
		"bucket_width": {}, "dimension": {}, "sort_by": {}, "provider": {}, "model": {},
		"endpoint_class": {}, "auth_type": {}, "service_tier": {}, "success": {},
		"error_class": {}, "status_code": {}, "token_quality": {}, "generated": {}, "result": {}, "source": {}, "session_id": {}, "proxy_request_id": {},
	}
	if operation == model.OperationRequestHealth {
		for _, name := range []string{"grain", "models", "forecast_hours"} {
			allowed[name] = struct{}{}
			if len(values[name]) > 1 {
				return model.Query{}, fmt.Errorf("query field %q may appear only once", name)
			}
		}
	}
	for name := range values {
		if name == "key_id" || name == "key_ids" {
			return model.Query{}, fmt.Errorf("key IDs are forbidden in query strings")
		}
		if _, ok := allowed[name]; !ok {
			return model.Query{}, fmt.Errorf("unknown query field %q", name)
		}
	}
	for _, name := range []string{"start", "end", "time_zone", "cursor", "page_size", "bucket_width", "dimension", "sort_by", "success", "generated"} {
		if len(values[name]) > 1 {
			return model.Query{}, fmt.Errorf("query field %q may appear only once", name)
		}
	}
	start, err := time.Parse(time.RFC3339Nano, values.Get("start"))
	if err != nil {
		return model.Query{}, fmt.Errorf("start must be an RFC 3339 UTC timestamp")
	}
	end, err := time.Parse(time.RFC3339Nano, values.Get("end"))
	if err != nil {
		return model.Query{}, fmt.Errorf("end must be an RFC 3339 UTC timestamp")
	}
	query := model.Query{
		SchemaVersion: model.QuerySchemaVersion, Operation: operation, Start: start,
		End: end, TimeZone: values.Get("time_zone"), Cursor: values.Get("cursor"),
		BucketWidth: values.Get("bucket_width"), Dimension: values.Get("dimension"),
		SortBy: model.LeaderboardSort(values.Get("sort_by")), Filters: make(map[string]json.RawMessage),
	}
	if operation == model.OperationRequestHealth {
		query.Grain = values.Get("grain")
		if raw, ok := values["models"]; ok {
			models, err := strconv.Atoi(raw[0])
			if err != nil {
				return model.Query{}, fmt.Errorf("models must be an integer between 1 and 20")
			}
			query.Models = &models
		}
		if raw, ok := values["forecast_hours"]; ok {
			hours, err := strconv.Atoi(raw[0])
			if err != nil {
				return model.Query{}, fmt.Errorf("forecast_hours must be an integer between 0 and 24")
			}
			query.ForecastHours = &hours
		}
	}
	if raw := values.Get("page_size"); raw != "" {
		query.PageSize, err = strconv.Atoi(raw)
		if err != nil {
			return model.Query{}, fmt.Errorf("page_size must be an integer")
		}
	}
	for _, name := range []string{"provider", "model", "endpoint_class", "auth_type", "service_tier", "error_class", "token_quality", "source", "session_id", "proxy_request_id"} {
		if entries, ok := values[name]; ok {
			encoded, errEncode := json.Marshal(entries)
			if errEncode != nil {
				return model.Query{}, errEncode
			}
			query.Filters[name] = encoded
		}
	}
	if raw := values.Get("result"); raw != "" {
		query.Filters["result"], _ = json.Marshal(raw)
	}
	for _, name := range []string{"success", "generated"} {
		if raw := values.Get(name); raw != "" {
			parsed, errParse := strconv.ParseBool(raw)
			if errParse != nil {
				return model.Query{}, fmt.Errorf("%s must be a boolean", name)
			}
			query.Filters[name], _ = json.Marshal(parsed)
		}
	}
	if entries, ok := values["status_code"]; ok {
		statuses := make([]int, 0, len(entries))
		for _, raw := range entries {
			status, errStatus := strconv.Atoi(raw)
			if errStatus != nil {
				return model.Query{}, fmt.Errorf("status_code must be an integer")
			}
			statuses = append(statuses, status)
		}
		query.Filters["status_code"], _ = json.Marshal(statuses)
	}
	if len(query.Filters) == 0 {
		query.Filters = nil
	}
	if err = query.Validate(); err != nil {
		return model.Query{}, err
	}
	if query.Cursor != "" && !query.CursorAllowedInGET() {
		return model.Query{}, fmt.Errorf("identity-bearing cursor is forbidden in GET queries")
	}
	return query, nil
}

// ParseViewerAnalyticsQuery applies the viewer's fixed key scope after it has
// rejected any key identity supplied by the client.
func ParseViewerAnalyticsQuery(values url.Values, operation model.Operation, keyID string) (model.Query, error) {
	query, err := analyticsGETQuery(values, operation)
	if err != nil {
		return model.Query{}, err
	}
	if !model.IsFullKeyID(keyID) {
		return model.Query{}, fmt.Errorf("invalid viewer scope")
	}
	query.KeyIDs = []string{keyID}
	if err = query.Validate(); err != nil {
		return model.Query{}, err
	}
	return query, nil
}

func parseAnalyticsBodyQuery(data []byte) (model.Query, error) {
	if len(data) == 0 || len(data) > model.MaxQueryBodyBytes {
		return model.Query{}, fmt.Errorf("query body exceeds its bounds")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var query model.Query
	if err := decoder.Decode(&query); err != nil {
		return model.Query{}, fmt.Errorf("decode query v1: %w", err)
	}
	if err := requireAnalyticsJSONEOF(decoder); err != nil {
		return model.Query{}, err
	}
	if query.Range != nil {
		if err := resolveAnalyticsRange(&query, time.Now().UTC()); err != nil {
			return model.Query{}, err
		}
	}
	if err := query.Validate(); err != nil {
		return model.Query{}, err
	}
	parsed, err := model.ParseQuery(data)
	if err == nil {
		if parsed.Range != nil {
			if err := resolveAnalyticsRange(&parsed, time.Now().UTC()); err != nil {
				return model.Query{}, err
			}
		}
		return parsed, nil
	}
	if query.Cursor == "" || err.Error() != "cursor query requires a cursor codec" {
		return model.Query{}, err
	}
	return query, nil
}

// resolveAnalyticsRange converts the v2 named range into the normalized query
// bounds consumed by v1-compatible readers. The original named range remains
// attached so adapters can echo the request form if desired.
func resolveAnalyticsRange(query *model.Query, now time.Time) error {
	if query == nil || query.Range == nil {
		return nil
	}
	if query.SchemaVersion != model.QuerySchemaVersionV2 {
		return fmt.Errorf("named ranges require query schema version %d", model.QuerySchemaVersionV2)
	}
	rangeRequest := query.Range
	if rangeRequest.TimeZone == "" && query.TimeZone != "" {
		copy := *rangeRequest
		copy.TimeZone = query.TimeZone
		rangeRequest = &copy
		query.Range = rangeRequest
	}
	if err := rangeRequest.Validate(); err != nil {
		return err
	}
	if _, err := time.LoadLocation(rangeRequest.TimeZone); err != nil {
		return fmt.Errorf("invalid IANA range time zone %q", rangeRequest.TimeZone)
	}
	var err error
	var start, end time.Time
	switch rangeRequest.Preset {
	case "today":
		start, end, err = aggregate.ResolveRange(aggregate.RangeToday, now, rangeRequest.TimeZone, 0)
		end = now
	case "yesterday":
		start, end, err = aggregate.ResolveRange(aggregate.RangeYesterday, now, rangeRequest.TimeZone, 0)
	case "this_week":
		start, end, err = aggregate.ResolveRange(aggregate.RangeCalendarWeek, now, rangeRequest.TimeZone, 0)
		end = now
	case "this_month":
		start, end, err = aggregate.ResolveRange(aggregate.RangeCalendarMonth, now, rangeRequest.TimeZone, 0)
		end = now
	case "prev_week":
		start, end, err = aggregate.ResolveRange(aggregate.RangePreviousWeek, now, rangeRequest.TimeZone, 0)
	case "prev_month":
		start, end, err = aggregate.ResolveRange(aggregate.RangePreviousMonth, now, rangeRequest.TimeZone, 0)
	case "this_year":
		start, end, err = aggregate.ResolveRange(aggregate.RangeCalendarYear, now, rangeRequest.TimeZone, 0)
		end = now
	case "prev_year":
		start, end, err = aggregate.ResolveRange(aggregate.RangePreviousYear, now, rangeRequest.TimeZone, 0)
	case "last_n_hours":
		start, end, err = aggregate.ResolveRange(aggregate.RangeRolling, now, rangeRequest.TimeZone, time.Duration(rangeRequest.N)*time.Hour)
	case "last_n_days":
		start, end, err = aggregate.ResolveRange(aggregate.RangeRolling, now, rangeRequest.TimeZone, time.Duration(rangeRequest.N)*24*time.Hour)
	case "custom":
		start, end = rangeRequest.Start, rangeRequest.End
	default:
		return fmt.Errorf("unsupported range preset %q", rangeRequest.Preset)
	}
	if err != nil {
		return err
	}
	if !start.Before(end) {
		return fmt.Errorf("range start must be before end")
	}
	query.Start, query.End, query.TimeZone = start.UTC(), end.UTC(), rangeRequest.TimeZone
	// Storage readers consume the normalized v1-compatible bounds. Keeping the
	// named form alongside populated bounds would violate Query.Validate's
	// mutually-exclusive range representation.
	query.Range = nil
	return nil
}

func decodeAnalyticsJSON(c *gin.Context, target any, limit int64) error {
	data, err := readBoundedBody(c, limit)
	if err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(target); err != nil {
		return err
	}
	return requireAnalyticsJSONEOF(decoder)
}

func readBoundedBody(c *gin.Context, limit int64) ([]byte, error) {
	if c == nil || c.Request == nil || c.Request.Body == nil {
		return nil, fmt.Errorf("request body is required")
	}
	data, err := io.ReadAll(io.LimitReader(c.Request.Body, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read request body")
	}
	if len(data) == 0 || int64(len(data)) > limit {
		return nil, fmt.Errorf("request body exceeds its bounds")
	}
	return data, nil
}

func requireAnalyticsJSONEOF(decoder interface{ Decode(any) error }) error {
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return fmt.Errorf("request must contain one JSON value")
	}
	return nil
}

func setAnalyticsNoStore(c *gin.Context) {
	c.Header("Cache-Control", "private, no-store")
	c.Header("Pragma", "no-cache")
	c.Header("Referrer-Policy", "no-referrer")
}

func writeAnalyticsInvalid(c *gin.Context, _ error) {
	writeAnalyticsEnvelope(c, http.StatusBadRequest, model.ErrorAnalyticsInvalidQuery, "The analytics query is invalid.")
}

func writeAnalyticsError(c *gin.Context, err error) {
	status, code, message := analyticsErrorStatus(err)
	cutoff := ""
	var retained retainedRangeReadError
	if errors.As(err, &retained) {
		cutoff = retained.cutoffRFC3339()
	}
	writeAnalyticsEnvelopeWithCutoff(c, status, code, message, cutoff)
}

// WriteAnalyticsAPIError lets the viewer router reuse the frozen error
// envelope without exposing internal error text.
func WriteAnalyticsAPIError(c *gin.Context, err error) {
	writeAnalyticsError(c, err)
}

func WriteAnalyticsInvalidQuery(c *gin.Context) {
	writeAnalyticsInvalid(c, nil)
}

func WriteAnalyticsThrottled(c *gin.Context) {
	writeAnalyticsEnvelope(c, http.StatusTooManyRequests, model.ErrorAnalyticsThrottled, "The analytics request was throttled.")
}

func SetAnalyticsNoStore(c *gin.Context) {
	setAnalyticsNoStore(c)
}

func analyticsErrorStatus(err error) (int, model.ErrorCode, string) {
	switch {
	case errors.Is(err, cpauk.ErrDisabled):
		return http.StatusNotFound, model.ErrorAnalyticsDisabled, "Analytics is disabled."
	case errors.Is(err, cpauk.ErrUnavailable), errors.Is(err, cpauk.ErrClosed):
		return http.StatusServiceUnavailable, model.ErrorAnalyticsUnavailable, "Analytics is unavailable."
	case errors.Is(err, maintenance.ErrJobRunning):
		return http.StatusConflict, model.ErrorAnalyticsMaintenance, "Analytics maintenance is in progress."
	case errors.Is(err, cpauk.ErrMaintenance):
		return http.StatusServiceUnavailable, model.ErrorAnalyticsMaintenance, "Analytics maintenance is in progress."
	case errors.Is(err, maintenance.ErrJobNotFound), errors.Is(err, ErrViewerNotFound):
		return http.StatusNotFound, model.ErrorAnalyticsInvalidQuery, "The analytics resource was not found."
	case errors.Is(err, ErrViewerCredentialInvalid), errors.Is(err, ErrViewerSessionInvalid):
		return http.StatusUnauthorized, model.ErrorAnalyticsInvalidQuery, "The viewer credential is invalid."
	case errors.Is(err, ErrViewerViewForbidden):
		return http.StatusForbidden, model.ErrorAnalyticsInvalidQuery, "This viewer cannot access the requested view."
	case errors.Is(err, ErrViewerCapacity):
		return http.StatusTooManyRequests, model.ErrorAnalyticsThrottled, "The analytics request was throttled."
	case errors.Is(err, cpauk.ErrInternal):
		return http.StatusInternalServerError, model.ErrorAnalyticsInternal, "The analytics request failed."
	case errors.Is(err, errAnalyticsRetainedTimeZonePartial):
		message := "Retained analytics are stored in a different time zone and cannot be rebucketed exactly."
		var detailed retainedTimeZoneReadError
		if errors.As(err, &detailed) && detailed.detail != "" {
			message += " " + detailed.detail
		}
		return http.StatusBadRequest, model.ErrorAnalyticsInvalidQuery, message
	case errors.Is(err, errAnalyticsRetainedRangePartial):
		message := "The analytics query is invalid."
		var retained retainedRangeReadError
		if errors.As(err, &retained) {
			message = "Events older than the retention cutoff " + retained.cutoffRFC3339() + " were compacted into rollups; narrow the range."
		}
		return http.StatusBadRequest, model.ErrorAnalyticsInvalidQuery, message
	case errors.Is(err, errAnalyticsInvalidRead):
		return http.StatusBadRequest, model.ErrorAnalyticsInvalidQuery, "The analytics query is invalid."
	default:
		return http.StatusInternalServerError, model.ErrorAnalyticsInternal, "The analytics request failed."
	}
}

func writeAnalyticsEnvelope(c *gin.Context, status int, code model.ErrorCode, message string) {
	writeAnalyticsEnvelopeWithCutoff(c, status, code, message, "")
}

// writeAnalyticsEnvelopeWithCutoff adds the machine-readable retention cutoff
// to the frozen error envelope. An empty cutoff omits the field.
func writeAnalyticsEnvelopeWithCutoff(c *gin.Context, status int, code model.ErrorCode, message, retentionCutoff string) {
	setAnalyticsNoStore(c)
	requestID := ""
	if c != nil && c.Request != nil {
		requestID = coreusage.ProxyRequestIDFromContext(c.Request.Context())
		if requestID == "" {
			requestID = logging.GetRequestID(c.Request.Context())
		}
	}
	c.AbortWithStatusJSON(status, model.ErrorEnvelope{Error: model.ErrorBody{
		Code: code, Message: message, RequestID: requestID, RetentionCutoff: retentionCutoff,
	}})
}

func classifyAnalyticsReadError(err error) error {
	if errors.Is(err, cpauk.ErrDisabled) || errors.Is(err, cpauk.ErrUnavailable) || errors.Is(err, cpauk.ErrInternal) || errors.Is(err, cpauk.ErrClosed) || errors.Is(err, cpauk.ErrMaintenance) {
		return err
	}
	if errors.Is(err, backend.ErrRetainedTimeZonePartial) {
		detail := ""
		var zoneErr backend.RetainedTimeZoneError
		if errors.As(err, &zoneErr) {
			detail = zoneErr.Detail()
		}
		return retainedTimeZoneReadError{detail: detail}
	}
	if errors.Is(err, backend.ErrRetainedRangePartial) {
		var rangeErr backend.RetainedRangeError
		if errors.As(err, &rangeErr) && !rangeErr.Cutoff.IsZero() {
			return retainedRangeReadError{cutoff: rangeErr.Cutoff}
		}
		return fmt.Errorf("%w", errAnalyticsInvalidRead)
	}
	message := err.Error()
	for _, prefix := range []string{
		"invalid cursor", "cursor does not", "cursor query", "unsupported cursor", "invalid events cursor",
		"invalid dimensions cursor", "invalid leaderboard cursor", "leaderboard cursor is stale", "key catalog cursor is stale",
	} {
		if strings.HasPrefix(message, prefix) {
			return fmt.Errorf("%w", errAnalyticsInvalidRead)
		}
	}
	return cpauk.ErrInternal
}

var errAnalyticsInvalidRead = errors.New("invalid analytics read query")
var errAnalyticsRetainedTimeZonePartial = errors.New("retained analytics time zone is partial")

// retainedTimeZoneReadError carries the store's zone/grain detail into the
// error envelope while staying matchable as errAnalyticsRetainedTimeZonePartial.
type retainedTimeZoneReadError struct {
	detail string
}

func (e retainedTimeZoneReadError) Error() string {
	if e.detail == "" {
		return errAnalyticsRetainedTimeZonePartial.Error()
	}
	return errAnalyticsRetainedTimeZonePartial.Error() + ": " + e.detail
}

func (e retainedTimeZoneReadError) Unwrap() error { return errAnalyticsRetainedTimeZonePartial }

var errAnalyticsRetainedRangePartial = errors.New("analytics range predates the retention cutoff")

// retainedRangeReadError carries the retention cutoff into the error envelope
// so the operator sees which range still holds raw events.
type retainedRangeReadError struct {
	cutoff time.Time
}

func (e retainedRangeReadError) Error() string {
	return errAnalyticsRetainedRangePartial.Error() + ": " + e.cutoffRFC3339()
}

func (e retainedRangeReadError) Unwrap() error { return errAnalyticsRetainedRangePartial }

func (e retainedRangeReadError) cutoffRFC3339() string {
	return e.cutoff.UTC().Format(time.RFC3339)
}

func analyticsCSVCell(value string) string {
	if value == "" {
		return value
	}
	switch value[0] {
	case '=', '+', '-', '@', '\t', '\r':
		return "'" + value
	default:
		return value
	}
}

func writeAnalyticsEventsCSV(ctx context.Context, writer io.Writer, reader cpauk.Reader, query model.Query, maxRows int) (int, error) {
	if query.Operation != model.OperationEvents {
		return 0, fmt.Errorf("exports support events queries only")
	}
	if maxRows < 1 || maxRows > model.MaxExportRows {
		return 0, fmt.Errorf("invalid export row limit")
	}
	csvWriter := csv.NewWriter(writer)
	if err := csvWriter.Write(analyticsEventExportColumns); err != nil {
		return 0, err
	}
	written := 0
	previousCursor := query.Cursor
	for {
		remaining := maxRows - written
		if remaining <= 0 {
			return written, modelExportTooLargeError{}
		}
		query.PageSize = min(remaining, model.MaxPageSize)
		page, err := readAnalyticsExportEvents(ctx, reader, query)
		if err != nil {
			return written, err
		}
		for _, event := range page.Events {
			values := analyticsEventExportValues(event)
			row := make([]string, 0, len(analyticsEventExportColumns))
			for _, column := range analyticsEventExportColumns {
				row = append(row, analyticsExportValueString(values[column]))
			}
			for index := range row {
				row[index] = analyticsCSVCell(row[index])
			}
			if err = csvWriter.Write(row); err != nil {
				return written, err
			}
			written++
		}
		if page.Meta.NextCursor == "" {
			break
		}
		if len(page.Events) == 0 || page.Meta.NextCursor == previousCursor {
			return written, cpauk.ErrInternal
		}
		query.Cursor = page.Meta.NextCursor
		previousCursor = query.Cursor
	}
	csvWriter.Flush()
	return written, csvWriter.Error()
}

func analyticsExportValueString(value any) string {
	if value == nil {
		return ""
	}
	switch typed := value.(type) {
	case string:
		return typed
	case *string:
		if typed == nil {
			return ""
		}
		return *typed
	case time.Time:
		return typed.UTC().Format(time.RFC3339Nano)
	case *time.Time:
		if typed == nil {
			return ""
		}
		return typed.UTC().Format(time.RFC3339Nano)
	case bool:
		return strconv.FormatBool(typed)
	case *bool:
		if typed == nil {
			return ""
		}
		return strconv.FormatBool(*typed)
	case int:
		return strconv.Itoa(typed)
	case int64:
		return strconv.FormatInt(typed, 10)
	case *int:
		if typed == nil {
			return ""
		}
		return strconv.Itoa(*typed)
	case *int64:
		if typed == nil {
			return ""
		}
		return strconv.FormatInt(*typed, 10)
	case *model.RawJSON:
		if typed == nil {
			return ""
		}
		return string(*typed)
	case json.RawMessage:
		return string(typed)
	case *model.PricingBreakdown, *model.OutputTiming, *model.ThroughputInfo, *model.ThroughputEstimate, *float64:
		encoded, _ := json.Marshal(typed)
		if string(encoded) == "null" {
			return ""
		}
		return string(encoded)
	case model.TokenUsage:
		encoded, _ := json.Marshal(typed)
		return string(encoded)
	case model.NanoUSD:
		return typed.String()
	case *model.NanoUSD:
		if typed == nil {
			return ""
		}
		return typed.String()
	default:
		return fmt.Sprint(typed)
	}
}

type modelExportTooLargeError struct{}

func (modelExportTooLargeError) Error() string { return "analytics export exceeds row limit" }
