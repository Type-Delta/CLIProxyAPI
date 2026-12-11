package management

import (
	"context"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	opendesign "github.com/router-for-me/CLIProxyAPI/v8/internal/auth/opendesign"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/misc"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// RequestOpenDesignToken starts the device activation flow and returns its URL.
func (h *Handler) RequestOpenDesignToken(c *gin.Context) {
	if h == nil || h.cfg == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "handler not initialized"})
		return
	}
	state, err := misc.GenerateRandomState()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to generate oauth state"})
		return
	}
	client := opendesign.NewClient(h.cfg)
	device, err := client.CreateDeviceAuthorization(PopulateAuthContext(context.Background(), c), "dev")
	if err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": "failed to start OpenDesign device flow"})
		return
	}
	RegisterOAuthSession(state, opendesign.Provider)
	payload := gin.H{"status": "ok", "url": device.ActivationURL, "state": state, "user_code": device.UserCode, "expires_at": device.ExpiresAt}
	bindOAuthSessionTarget(c, state, payload)
	go h.completeOpenDesignOAuth(PopulateAuthContext(context.Background(), c), state, device, client)
	c.JSON(http.StatusOK, payload)
}
func (h *Handler) completeOpenDesignOAuth(ctx context.Context, state string, device *opendesign.DeviceAuthorization, client *opendesign.Client) {
	token, err := opendesign.Poll(ctx, client, device)
	if err != nil {
		SetOAuthSessionError(state, "OpenDesign device authorization failed")
		return
	}
	if !IsOAuthSessionPending(state, opendesign.Provider) {
		return
	}
	workspace, err := client.CurrentWorkspace(ctx, token.ControlKey)
	if err != nil {
		SetOAuthSessionError(state, "OpenDesign workspace lookup failed")
		return
	}
	me, _ := client.Me(ctx, token.ControlKey)
	user := token.User
	if user == nil {
		user = &opendesign.User{}
	}
	email := strings.TrimSpace(user.Email)
	name := strings.TrimSpace(user.Name)
	if me != nil {
		if me.Email != "" {
			email = me.Email
		}
		if me.Name != "" {
			name = me.Name
		}
	}
	tier := workspace.PersonalMembershipTier
	if tier == "" {
		tier = workspace.PlanID
	}
	storage := &opendesign.TokenStorage{Type: opendesign.Provider, AuthKind: "oauth", RuntimeKey: token.RuntimeKey, ControlKey: token.ControlKey, ControlKeyID: token.ControlKeyID, WorkspaceID: workspace.WorkspaceID, WorkspaceName: workspace.WorkspaceName, Email: email, Name: name, UserID: user.ID, Tier: tier}
	fileName := "opendesign-" + strings.NewReplacer("@", "_at_", "/", "_", " ", "_").Replace(email) + ".json"
	if email == "" {
		fileName = fmt.Sprintf("opendesign-%d.json", time.Now().UnixMilli())
	}
	metadata := map[string]any{"type": opendesign.Provider, "auth_kind": "oauth", "runtime_key": token.RuntimeKey, "control_key": token.ControlKey, "control_key_id": token.ControlKeyID, "workspace_id": workspace.WorkspaceID, "workspace_name": workspace.WorkspaceName, "email": email, "name": name, "user_id": user.ID, "tier": tier}
	attrs := map[string]string{"auth_kind": "oauth", "base_url": client.RuntimeBaseURL, "api_key": token.RuntimeKey, "control_key": token.ControlKey, "workspace_id": workspace.WorkspaceID, "workspace_name": workspace.WorkspaceName, "tier": tier}
	record := &coreauth.Auth{ID: fileName, Provider: opendesign.Provider, FileName: fileName, Label: email, Storage: storage, Metadata: metadata, Attributes: attrs}
	if _, ok := h.commitAndCompleteBuiltinOAuthSession(ctx, state, opendesign.Provider, "", record, "Failed to save OpenDesign authentication tokens", false); !ok {
		return
	}
	_ = filepath.Separator
}
