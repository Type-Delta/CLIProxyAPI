package auth

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	opendesign "github.com/router-for-me/CLIProxyAPI/v8/internal/auth/opendesign"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// OpenDesignAuthenticator implements OpenDesign's custom device authorization flow.
type OpenDesignAuthenticator struct{}

func NewOpenDesignAuthenticator() Authenticator             { return &OpenDesignAuthenticator{} }
func (OpenDesignAuthenticator) Provider() string            { return opendesign.Provider }
func (OpenDesignAuthenticator) RefreshLead() *time.Duration { return nil }
func (OpenDesignAuthenticator) Login(ctx context.Context, cfg *config.Config, opts *LoginOptions) (*coreauth.Auth, error) {
	if cfg == nil {
		return nil, fmt.Errorf("cliproxy auth: configuration is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	client := opendesign.NewClient(cfg)
	cliVersion := "dev"
	if opts != nil && opts.Metadata != nil && strings.TrimSpace(opts.Metadata["cli_version"]) != "" {
		cliVersion = opts.Metadata["cli_version"]
	}
	device, err := client.CreateDeviceAuthorization(ctx, cliVersion)
	if err != nil {
		return nil, fmt.Errorf("opendesign: create device authorization: %w", err)
	}
	if device.ActivationURL == "" || device.DeviceID == "" || device.DeviceSecret == "" {
		return nil, fmt.Errorf("opendesign: device authorization response is incomplete")
	}
	fmt.Printf("OpenDesign activation URL:\n%s\n", device.ActivationURL)
	if device.UserCode != "" {
		fmt.Printf("OpenDesign user code: %s\n", device.UserCode)
	}
	if opts == nil || opts.Prompt == nil {
		return nil, fmt.Errorf("opendesign device login requires a prompt after opening the activation URL")
	}
	if _, errPrompt := opts.Prompt("Press Enter after approving the OpenDesign device: "); errPrompt != nil {
		return nil, errPrompt
	}
	token, err := opendesign.Poll(ctx, client, device)
	if err != nil {
		return nil, fmt.Errorf("opendesign: poll device authorization: %w", err)
	}
	var workspaceID, workspaceName, tier string
	if eligible, errList := client.DiscoverEligibleWorkspaces(ctx, token.ControlKey); errList == nil && len(eligible) > 0 {
		chosen := eligible[0]
		if len(eligible) > 1 && opts != nil && opts.Prompt != nil {
			fmt.Println("Eligible OpenDesign workspaces:")
			for i, ws := range eligible {
				plan := ws.Tier
				if plan == "" {
					plan = ws.Funding
				}
				fmt.Printf("  %d) %s (%s) [plan=%s, balance=$%s]\n", i+1, ws.WorkspaceName, ws.WorkspaceID, plan, ws.BalanceUSD)
			}
			answer, errPick := opts.Prompt(fmt.Sprintf("Select workspace [1-%d] (default 1): ", len(eligible)))
			if errPick != nil {
				return nil, errPick
			}
			if idx, errParse := strconv.Atoi(strings.TrimSpace(answer)); errParse == nil && idx >= 1 && idx <= len(eligible) {
				chosen = eligible[idx-1]
			}
		}
		workspaceID = chosen.WorkspaceID
		workspaceName = chosen.WorkspaceName
		tier = chosen.Tier
	} else {
		workspace, err := client.CurrentWorkspace(ctx, token.ControlKey)
		if err != nil {
			return nil, fmt.Errorf("opendesign: resolve workspace: %w", err)
		}
		workspaceID = workspace.WorkspaceID
		workspaceName = workspace.WorkspaceName
		tier = strings.TrimSpace(workspace.PersonalMembershipTier)
		if tier == "" {
			tier = workspace.PlanID
		}
	}
	me, err := client.Me(ctx, token.ControlKey)
	if err != nil {
		return nil, fmt.Errorf("opendesign: resolve identity: %w", err)
	}
	user := token.User
	if user == nil {
		user = &opendesign.User{}
	}
	email := strings.TrimSpace(me.Email)
	if email == "" {
		email = user.Email
	}
	name := strings.TrimSpace(me.Name)
	if name == "" {
		name = user.Name
	}
	userID := strings.TrimSpace(me.ID)
	if userID == "" {
		userID = strings.TrimSpace(user.ID)
	}
	accountKey := email
	if accountKey == "" {
		accountKey = userID
	}
	storage := &opendesign.TokenStorage{Type: opendesign.Provider, AuthKind: "oauth", RuntimeKey: token.RuntimeKey, ControlKey: token.ControlKey, ControlKeyID: token.ControlKeyID, WorkspaceID: workspaceID, WorkspaceName: workspaceName, Email: email, Name: name, UserID: userID, Tier: tier}
	fileName := opendesign.CredentialFileName(accountKey, workspaceID)
	metadata := map[string]any{"type": opendesign.Provider, "auth_kind": "oauth", "runtime_key": token.RuntimeKey, "control_key": token.ControlKey, "control_key_id": token.ControlKeyID, "workspace_id": workspaceID, "workspace_name": workspaceName, "email": email, "name": name, "user_id": userID, "tier": tier}
	attrs := map[string]string{"auth_kind": "oauth", "base_url": client.RuntimeBaseURL, "api_key": token.RuntimeKey, "control_key": token.ControlKey, "workspace_id": workspaceID, "workspace_name": workspaceName, "tier": tier}
	return &coreauth.Auth{ID: fileName, Provider: opendesign.Provider, FileName: fileName, Label: email, Storage: storage, Metadata: metadata, Attributes: attrs}, nil
}
