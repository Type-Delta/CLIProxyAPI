// Package opendesign implements the OpenDesign Go device login and quota API.
package opendesign

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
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
	WorkspaceType          string `json:"workspaceType"`
	PlanID                 string `json:"planId"`
	PersonalMembershipTier string `json:"personalMembershipTier"`
	IsDefault              bool   `json:"isDefault"`
	Role                   string `json:"role"`
}
type WorkspaceSummary struct {
	WorkspaceID    string `json:"workspaceId"`
	WorkspaceName  string `json:"workspaceName"`
	WorkspaceType  string `json:"workspaceType"`
	Role           string `json:"role"`
	MemberStatus   string `json:"memberStatus"`
	LifecycleState string `json:"lifecycleState"`
	IsDefault      bool   `json:"isDefault"`
	MemberCount    int    `json:"memberCount"`
}
type workspaceListResponse struct {
	Items []WorkspaceSummary `json:"items"`
}
type EligibleWorkspace struct {
	WorkspaceID   string     `json:"workspace_id"`
	WorkspaceName string     `json:"workspace_name"`
	WorkspaceType string     `json:"workspace_type,omitempty"`
	IsDefault     bool       `json:"is_default,omitempty"`
	Role          string     `json:"role,omitempty"`
	Eligible      bool       `json:"eligible"`
	Funding       string     `json:"funding,omitempty"`
	FundingCheck  string     `json:"funding_check,omitempty"`
	Tier          string     `json:"tier,omitempty"`
	BalanceUSD    string     `json:"balance_usd,omitempty"`
	Windows       []QuotaBar `json:"windows,omitempty"`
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
func (c *Client) ListWorkspaces(ctx context.Context, controlKey string) ([]WorkspaceSummary, error) {
	var out workspaceListResponse
	err := c.request(ctx, http.MethodGet, c.endpoint("workspaces"), controlKey, nil, &out)
	if err != nil {
		return nil, err
	}
	return out.Items, nil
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
	WorkspaceID  string     `json:"workspaceId"`
	BalanceUSD   string     `json:"balanceUsd"`
	Funding      string     `json:"funding"`
	FundingCheck string     `json:"fundingCheck"`
	BillingMode  string     `json:"billingMode"`
	CodingPlan   CodingPlan `json:"codingPlan"`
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
	ID               string    `json:"id"`
	RemainingPercent float64   `json:"remaining_percent"`
	ResetAt          time.Time `json:"resets_at"`
	Used             int64     `json:"used_credits"`
	Limit            int64     `json:"limit_credits"`
}

// IsEligible reports whether a workspace can fund inference via a coding plan
// or an available pay-as-you-go positive USD balance.
func (p *Preflight) IsEligible() bool {
	if p == nil {
		return false
	}
	if p.CodingPlan.Eligible {
		return true
	}
	if strings.EqualFold(strings.TrimSpace(p.FundingCheck), "available") {
		if bal, err := strconv.ParseFloat(strings.TrimSpace(p.BalanceUSD), 64); err == nil && !math.IsNaN(bal) && !math.IsInf(bal, 0) && bal > 0 {
			return true
		}
	}
	return false
}

// DiscoverEligibleWorkspaces lists all workspaces accessible by controlKey,
// probes each unique active workspace's billing preflight, and returns the
// eligible ones (coding plan or positive available USD balance) in a stable
// display order. Any preflight failure returns an error so eligible workspaces
// are not silently omitted.
func (c *Client) DiscoverEligibleWorkspaces(ctx context.Context, controlKey string) ([]EligibleWorkspace, error) {
	items, err := c.ListWorkspaces(ctx, controlKey)
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, nil
	}
	unique := make([]WorkspaceSummary, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	for _, item := range items {
		wsID := strings.TrimSpace(item.WorkspaceID)
		if wsID == "" {
			continue
		}
		if item.LifecycleState != "" && !strings.EqualFold(strings.TrimSpace(item.LifecycleState), "active") {
			continue
		}
		if _, dup := seen[wsID]; dup {
			continue
		}
		seen[wsID] = struct{}{}
		item.WorkspaceID = wsID
		unique = append(unique, item)
	}
	if len(unique) == 0 {
		return nil, nil
	}
	type probeResult struct {
		ws  EligibleWorkspace
		ok  bool
		err error
	}
	results := make([]probeResult, len(unique))
	var wg sync.WaitGroup
	sem := make(chan struct{}, 6)
	for i, item := range unique {
		wg.Add(1)
		go func(idx int, summary WorkspaceSummary) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				results[idx] = probeResult{err: ctx.Err()}
				return
			}
			pf, errPF := c.Preflight(ctx, controlKey, summary.WorkspaceID)
			if errPF != nil {
				results[idx] = probeResult{err: fmt.Errorf("preflight workspace %s: %w", summary.WorkspaceID, errPF)}
				return
			}
			if pf == nil || !pf.IsEligible() {
				return
			}
			bars, _ := pf.Bars()
			tier := strings.TrimSpace(pf.CodingPlan.Tier)
			funding := strings.TrimSpace(pf.Funding)
			if funding == "" {
				if pf.CodingPlan.Eligible {
					funding = "coding_plan"
				} else {
					funding = "gateway"
				}
			}
			results[idx] = probeResult{
				ok: true,
				ws: EligibleWorkspace{
					WorkspaceID:   summary.WorkspaceID,
					WorkspaceName: strings.TrimSpace(summary.WorkspaceName),
					WorkspaceType: strings.TrimSpace(summary.WorkspaceType),
					IsDefault:     summary.IsDefault,
					Role:          strings.TrimSpace(summary.Role),
					Eligible:      true,
					Funding:       funding,
					FundingCheck:  strings.TrimSpace(pf.FundingCheck),
					Tier:          tier,
					BalanceUSD:    strings.TrimSpace(pf.BalanceUSD),
					Windows:       bars,
				},
			}
		}(i, item)
	}
	wg.Wait()
	if errCtx := ctx.Err(); errCtx != nil {
		return nil, errCtx
	}
	out := make([]EligibleWorkspace, 0, len(unique))
	for _, r := range results {
		if r.err != nil {
			return nil, r.err
		}
		if r.ok {
			out = append(out, r.ws)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		// Coding plan workspaces first, then gateway USD balance, then default workspace, then name/ID.
		iPlan := out[i].Tier != ""
		jPlan := out[j].Tier != ""
		if iPlan != jPlan {
			return iPlan
		}
		if out[i].IsDefault != out[j].IsDefault {
			return out[i].IsDefault
		}
		iName := strings.ToLower(out[i].WorkspaceName)
		jName := strings.ToLower(out[j].WorkspaceName)
		if iName != jName {
			return iName < jName
		}
		return out[i].WorkspaceID < out[j].WorkspaceID
	})
	return out, nil
}

// CredentialFileName returns a collision-resistant credential filename scoped
// to both the account identifier (email or user ID) and workspace ID.
func CredentialFileName(account, workspaceID string) string {
	trimmedAccount := strings.TrimSpace(account)
	trimmedWS := strings.TrimSpace(workspaceID)
	replacedAccount := strings.NewReplacer("@", "_at_", "/", "_", "\\", "_", " ", "_").Replace(trimmedAccount)
	safeAccount := sanitizeFileToken(replacedAccount)
	safeWS := sanitizeFileToken(trimmedWS)
	sum := sha256.Sum256([]byte(strings.ToLower(trimmedAccount) + "\x00" + trimmedWS))
	hash := hex.EncodeToString(sum[:4])
	switch {
	case safeAccount != "" && safeWS != "":
		return "opendesign-" + safeAccount + "-" + safeWS + "-" + hash + ".json"
	case safeWS != "":
		return "opendesign-" + safeWS + "-" + hash + ".json"
	case safeAccount != "":
		return "opendesign-" + safeAccount + "-" + hash + ".json"
	default:
		return "opendesign-" + hash + ".json"
	}
}

func sanitizeFileToken(s string) string {
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return strings.Trim(b.String(), "._")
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
