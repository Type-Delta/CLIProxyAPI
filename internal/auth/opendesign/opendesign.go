// Package opendesign implements the OpenDesign Go device login and quota API.
package opendesign

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
)

const (
	Provider              = "opendesign"
	DefaultAPIBaseURL     = "https://amr-api.open-design.ai/api/v1"
	DefaultRuntimeBaseURL = "https://amr-link.open-design.ai/v1"
	DefaultProfile        = "prod"
)

type DeviceAuthorization struct {
	DeviceID            string    `json:"deviceId"`
	UserCode            string    `json:"userCode"`
	Status              string    `json:"status"`
	ExpiresAt           time.Time `json:"expiresAt"`
	DeviceSecret        string    `json:"deviceSecret"`
	ActivationURL       string    `json:"activationUrl"`
	PollIntervalSeconds int       `json:"pollIntervalSeconds"`
}

type User struct {
	ID         string `json:"id"`
	AuthUserID string `json:"authUserId"`
	Email      string `json:"email"`
	Name       string `json:"name"`
	Image      string `json:"image"`
	Status     string `json:"status"`
	Plan       string `json:"plan"`
}
type DeviceToken struct {
	Status            string `json:"status"`
	ControlKeyID      string `json:"controlKeyId"`
	ControlKey        string `json:"controlKey"`
	RuntimeKey        string `json:"runtimeKey"`
	ApprovedAppUserID string `json:"approvedAppUserId"`
	User              *User  `json:"user"`
}
type Workspace struct {
	WorkspaceID            string `json:"workspaceId"`
	WorkspaceName          string `json:"workspaceName"`
	PlanID                 string `json:"planId"`
	PersonalMembershipTier string `json:"personalMembershipTier"`
}
type Me struct {
	ID         string `json:"id"`
	Email      string `json:"email"`
	Name       string `json:"name"`
	BalanceUSD string `json:"balanceUsd"`
}

type TokenStorage struct {
	Type          string         `json:"type"`
	AuthKind      string         `json:"auth_kind,omitempty"`
	RuntimeKey    string         `json:"runtime_key"`
	ControlKey    string         `json:"control_key"`
	ControlKeyID  string         `json:"control_key_id,omitempty"`
	WorkspaceID   string         `json:"workspace_id"`
	WorkspaceName string         `json:"workspace_name,omitempty"`
	Email         string         `json:"email,omitempty"`
	Name          string         `json:"name,omitempty"`
	UserID        string         `json:"user_id,omitempty"`
	Tier          string         `json:"tier,omitempty"`
	Label         string         `json:"label,omitempty"`
	Disabled      bool           `json:"disabled,omitempty"`
	Priority      int            `json:"priority,omitempty"`
	Metadata      map[string]any `json:"-"`
}

func (s *TokenStorage) SetMetadata(m map[string]any) { s.Metadata = m }
func (s *TokenStorage) SaveTokenToFile(path string) error {
	if s == nil {
		return fmt.Errorf("opendesign token storage is nil")
	}
	if path == "" {
		return fmt.Errorf("opendesign auth path is empty")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create auth directory: %w", err)
	}
	data := map[string]any{"type": Provider, "auth_kind": "oauth", "runtime_key": s.RuntimeKey, "control_key": s.ControlKey, "workspace_id": s.WorkspaceID}
	for k, v := range map[string]any{"control_key_id": s.ControlKeyID, "workspace_name": s.WorkspaceName, "email": s.Email, "name": s.Name, "user_id": s.UserID, "tier": s.Tier, "label": s.Label} {
		if strings.TrimSpace(fmt.Sprint(v)) != "" {
			data[k] = v
		}
	}
	if s.Disabled {
		data["disabled"] = true
	}
	if s.Priority != 0 {
		data["priority"] = s.Priority
	}
	for k, v := range s.Metadata {
		if k == "runtime_key" || k == "control_key" {
			continue
		}
		data[k] = v
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("encode opendesign auth: %w", err)
	}
	if err = os.WriteFile(path, raw, 0o600); err != nil {
		return fmt.Errorf("write opendesign auth: %w", err)
	}
	return nil
}

type Client struct {
	HTTPClient     *http.Client
	APIBaseURL     string
	RuntimeBaseURL string
	Profile        string
	Host           string
}

func NewClient(cfg *config.Config) *Client {
	c := &http.Client{}
	if cfg != nil {
		c = util.SetProxy(&cfg.SDKConfig, c)
	}
	return &Client{HTTPClient: c, APIBaseURL: DefaultAPIBaseURL, RuntimeBaseURL: DefaultRuntimeBaseURL, Profile: DefaultProfile, Host: "cliproxyapi"}
}
func NewClientWithHTTPClient(c *http.Client, apiBase string) *Client {
	if c == nil {
		c = &http.Client{}
	}
	return &Client{HTTPClient: c, APIBaseURL: strings.TrimRight(apiBase, "/"), RuntimeBaseURL: DefaultRuntimeBaseURL, Profile: DefaultProfile, Host: "cliproxyapi"}
}
func (c *Client) endpoint(path string) string {
	return strings.TrimRight(c.APIBaseURL, "/") + "/" + strings.TrimLeft(path, "/")
}
func (c *Client) request(ctx context.Context, method, endpoint, token string, payload any, out any) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var body io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &HTTPError{StatusCode: resp.StatusCode, Body: string(raw)}
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("decode OpenDesign response: %w", err)
		}
	}
	return nil
}

type HTTPError struct {
	StatusCode int
	Body       string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("OpenDesign request failed with status %d: %s", e.StatusCode, strings.TrimSpace(e.Body))
}
func (c *Client) CreateDeviceAuthorization(ctx context.Context, cliVersion string) (*DeviceAuthorization, error) {
	var out DeviceAuthorization
	err := c.request(ctx, http.MethodPost, c.endpoint("cli/device-authorizations"), "", map[string]string{"host": c.Host, "profile": c.Profile, "cliVersion": cliVersion}, &out)
	return &out, err
}
func (c *Client) PollDeviceToken(ctx context.Context, deviceID, deviceSecret string) (*DeviceToken, error) {
	var out DeviceToken
	err := c.request(ctx, http.MethodPost, c.endpoint("cli/device-authorizations/"+deviceID+"/token"), "", map[string]string{"deviceSecret": deviceSecret}, &out)
	return &out, err
}
func (c *Client) CurrentWorkspace(ctx context.Context, controlKey string) (*Workspace, error) {
	var out Workspace
	err := c.request(ctx, http.MethodGet, c.endpoint("workspaces/current"), controlKey, nil, &out)
	return &out, err
}
func (c *Client) Me(ctx context.Context, controlKey string) (*Me, error) {
	var out Me
	err := c.request(ctx, http.MethodGet, c.endpoint("me"), controlKey, nil, &out)
	return &out, err
}
func (c *Client) Preflight(ctx context.Context, controlKey, workspaceID string) (*Preflight, error) {
	var out Preflight
	reqURL := c.endpoint("workspaces/" + workspaceID + "/billing/preflight")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+controlKey)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("x-vela-workspace-id", workspaceID)
	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &HTTPError{StatusCode: resp.StatusCode, Body: string(raw)}
	}
	if err = json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	if out.WorkspaceID != workspaceID {
		return nil, fmt.Errorf("OpenDesign preflight workspace mismatch: got %q, want %q", out.WorkspaceID, workspaceID)
	}
	return &out, nil
}

type Preflight struct {
	WorkspaceID string     `json:"workspaceId"`
	BalanceUSD  string     `json:"balanceUsd"`
	CodingPlan  CodingPlan `json:"codingPlan"`
}
type CodingPlan struct {
	Eligible bool              `json:"eligible"`
	Tier     string            `json:"tier"`
	Windows  []PreflightWindow `json:"windows"`
}
type PreflightWindow struct {
	DurationSeconds  int64     `json:"durationSeconds"`
	UsedCredits      string    `json:"usedCredits"`
	LimitCredits     string    `json:"limitCredits"`
	RemainingCredits string    `json:"remainingCredits"`
	ResetsAt         time.Time `json:"resetsAt"`
}
type QuotaBar struct {
	ID               string
	RemainingPercent float64
	ResetAt          time.Time
	Used             int64
	Limit            int64
}

func (p *Preflight) Bars() ([]QuotaBar, error) {
	if p == nil || !p.CodingPlan.Eligible {
		return nil, nil
	}
	out := make([]QuotaBar, 0, 2)
	for _, w := range p.CodingPlan.Windows {
		id := ""
		switch w.DurationSeconds {
		case 18000:
			id = "opendesign-five-hour"
		case 604800:
			id = "opendesign-weekly"
		default:
			continue
		}
		// Credits arrive as decimal strings; integers are typical but fractions are accepted.
		used, err := strconv.ParseFloat(strings.TrimSpace(w.UsedCredits), 64)
		if err != nil || math.IsNaN(used) || math.IsInf(used, 0) {
			return nil, fmt.Errorf("invalid used credits %q", w.UsedCredits)
		}
		limit, err := strconv.ParseFloat(strings.TrimSpace(w.LimitCredits), 64)
		if err != nil || math.IsNaN(limit) || math.IsInf(limit, 0) {
			return nil, fmt.Errorf("invalid limit credits %q", w.LimitCredits)
		}
		if limit <= 0 {
			continue
		}
		used = min(max(used, 0), limit)
		out = append(out, QuotaBar{ID: id, RemainingPercent: 100 * (limit - used) / limit, ResetAt: w.ResetsAt, Used: int64(math.Round(used)), Limit: int64(math.Round(limit))})
	}
	return out, nil
}
func Poll(ctx context.Context, c *Client, auth *DeviceAuthorization) (*DeviceToken, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if auth == nil {
		return nil, fmt.Errorf("device authorization is nil")
	}
	interval := time.Duration(auth.PollIntervalSeconds) * time.Second
	if interval <= 0 {
		interval = 2 * time.Second
	}
	for {
		if ctx != nil {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			default:
			}
		}
		token, err := c.PollDeviceToken(ctx, auth.DeviceID, auth.DeviceSecret)
		if err != nil {
			return nil, err
		}
		if token.ControlKey != "" && token.RuntimeKey != "" {
			return token, nil
		}
		if token.Status != "pending" {
			return nil, fmt.Errorf("OpenDesign device authorization ended with status %q", token.Status)
		}
		timer := time.NewTimer(interval)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		}
	}
}
func ErrorKind(status int, code string) string {
	code = strings.ToLower(strings.TrimSpace(code))
	if status == http.StatusUnauthorized {
		return "auth"
	}
	if strings.Contains(code, "tier_model_not_entitled") || strings.Contains(code, "tier_request_kind_not_entitled") {
		return "model"
	}
	if status == http.StatusTooManyRequests || status == http.StatusPaymentRequired || (status == http.StatusForbidden && (strings.Contains(code, "insufficient") || strings.Contains(code, "exhausted"))) {
		return "quota"
	}
	return "other"
}
