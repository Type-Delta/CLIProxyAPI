package auth

import (
	"context"
	"fmt"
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
	workspace, err := client.CurrentWorkspace(ctx, token.ControlKey)
	if err != nil {
		return nil, fmt.Errorf("opendesign: resolve workspace: %w", err)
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
	tier := strings.TrimSpace(workspace.PersonalMembershipTier)
	if tier == "" {
		tier = workspace.PlanID
	}
	storage := &opendesign.TokenStorage{Type: opendesign.Provider, AuthKind: "oauth", RuntimeKey: token.RuntimeKey, ControlKey: token.ControlKey, ControlKeyID: token.ControlKeyID, WorkspaceID: workspace.WorkspaceID, WorkspaceName: workspace.WorkspaceName, Email: email, Name: name, UserID: user.ID, Tier: tier}
	fileName := "opendesign-" + strings.NewReplacer("@", "_at_", "/", "_", " ", "_").Replace(email) + ".json"
	if email == "" {
		fileName = "opendesign-" + fmt.Sprint(time.Now().UnixMilli()) + ".json"
	}
	metadata := map[string]any{"type": opendesign.Provider, "auth_kind": "oauth", "runtime_key": token.RuntimeKey, "control_key": token.ControlKey, "control_key_id": token.ControlKeyID, "workspace_id": workspace.WorkspaceID, "workspace_name": workspace.WorkspaceName, "email": email, "name": name, "user_id": user.ID, "tier": tier}
	attrs := map[string]string{"auth_kind": "oauth", "base_url": client.RuntimeBaseURL, "api_key": token.RuntimeKey, "control_key": token.ControlKey, "workspace_id": workspace.WorkspaceID, "workspace_name": workspace.WorkspaceName, "tier": tier}
	return &coreauth.Auth{ID: fileName, Provider: opendesign.Provider, FileName: fileName, Label: email, Storage: storage, Metadata: metadata, Attributes: attrs}, nil
}
