package management

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/gin-gonic/gin"
	opendesign "github.com/router-for-me/CLIProxyAPI/v8/internal/auth/opendesign"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/misc"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

type openDesignWorkspaceOption struct {
	opendesign.EligibleWorkspace
	AlreadyAdded bool `json:"already_added,omitempty"`
}

type openDesignPendingSelection struct {
	Token          *opendesign.DeviceToken
	Email          string
	Name           string
	UserID         string
	RuntimeBaseURL string
	Workspaces     []openDesignWorkspaceOption
}

type openDesignConfirmItemResult struct {
	WorkspaceID string `json:"workspace_id"`
	Action      string `json:"action"`
	AuthID      string `json:"auth_id,omitempty"`
	Saved       bool   `json:"saved,omitempty"`
	Adopted     *bool  `json:"adopted,omitempty"`
	Removed     bool   `json:"removed,omitempty"`
	Error       string `json:"error,omitempty"`
}

var newOpenDesignOAuthClient = func(cfg *config.Config, proxyURL string) *opendesign.Client {
	if strings.TrimSpace(proxyURL) != "" {
		copied := config.Config{}
		if cfg != nil {
			copied = *cfg
		}
		copied.ProxyURL = strings.TrimSpace(proxyURL)
		return opendesign.NewClient(&copied)
	}
	return opendesign.NewClient(cfg)
}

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
	sessionProxyURL := oauthSessionProxyURLFromContext(c)
	client := newOpenDesignOAuthClient(h.cfg, sessionProxyURL)
	device, err := client.CreateDeviceAuthorization(PopulateAuthContext(context.Background(), c), "dev")
	if err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": "failed to start OpenDesign device flow"})
		return
	}
	RegisterOAuthSessionWithProxy(state, opendesign.Provider, sessionProxyURL)
	payload := gin.H{"status": "ok", "url": device.ActivationURL, "state": state, "user_code": device.UserCode, "expires_at": device.ExpiresAt}
	bindOAuthSessionTarget(c, state, payload)
	baseCtx := PopulateAuthContext(context.Background(), c)
	go h.completeOpenDesignOAuth(baseCtx, state, sessionProxyURL, device, client)
	c.JSON(http.StatusOK, payload)
}

func (h *Handler) completeOpenDesignOAuth(ctx context.Context, state, sessionProxyURL string, device *opendesign.DeviceAuthorization, client *opendesign.Client) {
	pollCtx, cancelPoll := context.WithCancel(ctx)
	defer cancelPoll()
	go watchOAuthSessionCancel(pollCtx, cancelPoll, state, opendesign.Provider)

	token, err := opendesign.Poll(pollCtx, client, device)
	if err != nil {
		if !IsOAuthSessionPending(state, opendesign.Provider) {
			return
		}
		SetOAuthSessionError(state, "OpenDesign device authorization failed")
		return
	}
	if !IsOAuthSessionPending(state, opendesign.Provider) {
		return
	}

	me, _ := client.Me(pollCtx, token.ControlKey)
	user := token.User
	if user == nil {
		user = &opendesign.User{}
	}
	email := strings.TrimSpace(user.Email)
	name := strings.TrimSpace(user.Name)
	userID := strings.TrimSpace(user.ID)
	if me != nil {
		if strings.TrimSpace(me.Email) != "" {
			email = strings.TrimSpace(me.Email)
		}
		if strings.TrimSpace(me.Name) != "" {
			name = strings.TrimSpace(me.Name)
		}
		if userID == "" && strings.TrimSpace(me.ID) != "" {
			userID = strings.TrimSpace(me.ID)
		}
	}

	// Targeted credential recovery re-authenticates one existing credential directly
	// without showing the multi-workspace picker.
	if target, hasTarget := GetOAuthSessionTarget(state); hasTarget && strings.TrimSpace(target.AuthID) != "" {
		h.completeTargetedOpenDesignOAuth(pollCtx, state, sessionProxyURL, target, token, email, name, userID, client)
		return
	}

	eligible, errDiscover := client.DiscoverEligibleWorkspaces(pollCtx, token.ControlKey)
	if errDiscover != nil {
		if !IsOAuthSessionPending(state, opendesign.Provider) {
			return
		}
		SetOAuthSessionError(state, "OpenDesign workspace discovery failed")
		return
	}
	if len(eligible) == 0 {
		SetOAuthSessionError(state, "No eligible OpenDesign workspaces found (coding plan or positive USD balance required)")
		return
	}

	existingByWS := h.existingOpenDesignAuthsForAccount(email, userID)
	options := make([]openDesignWorkspaceOption, 0, len(eligible))
	for _, ws := range eligible {
		options = append(options, openDesignWorkspaceOption{
			EligibleWorkspace: ws,
			AlreadyAdded:      len(existingByWS[ws.WorkspaceID]) > 0,
		})
	}
	sel := &openDesignPendingSelection{
		Token:          token,
		Email:          email,
		Name:           name,
		UserID:         userID,
		RuntimeBaseURL: client.RuntimeBaseURL,
		Workspaces:     options,
	}
	SetOAuthSessionOpenDesignSelection(state, sel)
}

func (h *Handler) completeTargetedOpenDesignOAuth(ctx context.Context, state, sessionProxyURL string, target oauthRecoveryTarget, token *opendesign.DeviceToken, email, name, userID string, client *opendesign.Client) {
	workspaceID := strings.TrimSpace(target.WorkspaceID)
	var workspaceName, tier string
	if h != nil && h.authManager != nil {
		if existing, ok := h.authManager.GetByID(target.AuthID); ok && existing != nil {
			if workspaceID == "" {
				workspaceID = openDesignAuthField(existing, "workspace_id")
			}
			workspaceName = openDesignAuthField(existing, "workspace_name")
			tier = openDesignAuthField(existing, "tier")
		}
	}
	if workspaceID != "" {
		items, errList := client.ListWorkspaces(ctx, token.ControlKey)
		if errList != nil {
			SetOAuthSessionError(state, "OpenDesign workspace verification failed")
			return
		}
		found := false
		for _, item := range items {
			if strings.TrimSpace(item.WorkspaceID) == workspaceID {
				found = true
				if strings.TrimSpace(item.WorkspaceName) != "" {
					workspaceName = strings.TrimSpace(item.WorkspaceName)
				}
				break
			}
		}
		if !found {
			SetOAuthSessionError(state, "Authenticated OpenDesign account cannot access the target workspace")
			return
		}
		pf, errPF := client.Preflight(ctx, token.ControlKey, workspaceID)
		if errPF != nil || pf == nil {
			SetOAuthSessionError(state, "Authenticated OpenDesign account cannot access the target workspace")
			return
		}
		if t := strings.TrimSpace(pf.CodingPlan.Tier); t != "" {
			tier = t
		}
	} else {
		workspace, errCur := client.CurrentWorkspace(ctx, token.ControlKey)
		if errCur != nil || strings.TrimSpace(workspace.WorkspaceID) == "" {
			SetOAuthSessionError(state, "OpenDesign workspace lookup failed")
			return
		}
		workspaceID = strings.TrimSpace(workspace.WorkspaceID)
		workspaceName = strings.TrimSpace(workspace.WorkspaceName)
		pf, errPF := client.Preflight(ctx, token.ControlKey, workspaceID)
		if errPF != nil || pf == nil {
			SetOAuthSessionError(state, "Authenticated OpenDesign account cannot access the target workspace")
			return
		}
		tier = strings.TrimSpace(pf.CodingPlan.Tier)
		if tier == "" {
			tier = strings.TrimSpace(workspace.PersonalMembershipTier)
		}
		if tier == "" {
			tier = strings.TrimSpace(workspace.PlanID)
		}
	}
	record := buildOpenDesignAuthRecord(token, email, name, userID, client.RuntimeBaseURL, workspaceID, workspaceName, tier)
	_, _ = h.commitAndCompleteBuiltinOAuthSession(ctx, state, opendesign.Provider, sessionProxyURL, record, "Failed to save OpenDesign authentication tokens", false)
}

// ConfirmOpenDesignWorkspaces applies the user's workspace selection for a
// pending OpenDesign OAuth session: adding/updating selected workspaces and
// removing any already-added workspaces for the same account that were deselected.
func (h *Handler) ConfirmOpenDesignWorkspaces(c *gin.Context) {
	if h == nil || h.cfg == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "handler not initialized"})
		return
	}
	var req struct {
		State        string    `json:"state"`
		WorkspaceIDs *[]string `json:"workspace_ids"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}
	state := strings.TrimSpace(req.State)
	if err := ValidateOAuthState(state); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid state"})
		return
	}
	if req.WorkspaceIDs == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "workspace_ids array is required"})
		return
	}

	session, ok := oauthSessions.Get(state)
	if !ok {
		c.JSON(http.StatusNotFound, gin.H{"error": "unknown or expired state"})
		return
	}
	if !strings.EqualFold(session.Provider, opendesign.Provider) || session.OpenDesign == nil {
		c.JSON(http.StatusConflict, gin.H{"error": "oauth session is not awaiting workspace selection"})
		return
	}
	sel := session.OpenDesign
	byID := make(map[string]openDesignWorkspaceOption, len(sel.Workspaces))
	for _, ws := range sel.Workspaces {
		byID[ws.WorkspaceID] = ws
	}

	rawIDs := *req.WorkspaceIDs
	selectedIDs := make([]string, 0, len(rawIDs))
	selectedSet := make(map[string]struct{}, len(rawIDs))
	for _, raw := range rawIDs {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if _, dup := selectedSet[id]; dup {
			continue
		}
		if _, exists := byID[id]; !exists {
			c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("workspace %q is not available in this session", id)})
			return
		}
		selectedSet[id] = struct{}{}
		selectedIDs = append(selectedIDs, id)
	}

	toRemove := make([]openDesignWorkspaceOption, 0)
	for _, ws := range sel.Workspaces {
		if !ws.AlreadyAdded {
			continue
		}
		if _, keep := selectedSet[ws.WorkspaceID]; !keep {
			toRemove = append(toRemove, ws)
		}
	}
	if len(selectedIDs) == 0 && len(toRemove) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "select at least one workspace to add or deselect an existing workspace to remove"})
		return
	}

	if errGuard := claimOAuthSessionCommit(state, opendesign.Provider); errGuard != nil {
		c.JSON(http.StatusConflict, gin.H{"error": "oauth session is no longer pending"})
		return
	}

	ctx := withV8AuthFileMutation(PopulateAuthContext(context.Background(), c))
	existingByWS := h.existingOpenDesignAuthsForAccount(sel.Email, sel.UserID)

	savedIDs := make([]string, 0, len(selectedIDs))
	removedIDs := make([]string, 0, len(toRemove))
	results := make([]openDesignConfirmItemResult, 0, len(selectedIDs)+len(toRemove))
	var failed []string

	for _, id := range selectedIDs {
		ws := byID[id]
		record := buildOpenDesignAuthRecord(sel.Token, sel.Email, sel.Name, sel.UserID, sel.RuntimeBaseURL, ws.WorkspaceID, ws.WorkspaceName, ws.Tier)
		// Reuse an existing credential file for this account+workspace (including legacy email-only files)
		// so re-adding updates the credential in place instead of creating a duplicate.
		if existingList := existingByWS[ws.WorkspaceID]; len(existingList) > 0 && existingList[0] != nil {
			reuseOpenDesignAuthTarget(record, existingList[0])
		}
		applySessionProxyToAuthRecord(record, session.ProxyURL)
		savedPath, errSave := h.saveTokenRecord(ctx, record)
		persisted := strings.TrimSpace(savedPath) != ""
		adopted := errSave == nil
		if errSave != nil && !persisted {
			failed = append(failed, ws.WorkspaceID)
			results = append(results, openDesignConfirmItemResult{
				WorkspaceID: ws.WorkspaceID,
				Action:      "save",
				AuthID:      record.ID,
				Saved:       false,
				Adopted:     &adopted,
				Error:       errSave.Error(),
			})
			continue
		}
		savedIDs = append(savedIDs, record.ID)
		item := openDesignConfirmItemResult{
			WorkspaceID: ws.WorkspaceID,
			Action:      "save",
			AuthID:      record.ID,
			Saved:       true,
			Adopted:     &adopted,
		}
		if errSave != nil {
			item.Error = errSave.Error()
		}
		results = append(results, item)
	}

	for _, ws := range toRemove {
		existingList := existingByWS[ws.WorkspaceID]
		if len(existingList) == 0 {
			continue
		}
		wsRemovedCount := 0
		var errs []string
		var lastID string
		for _, existing := range existingList {
			if existing == nil {
				continue
			}
			lastID = existing.ID
			if errDel := h.deleteOpenDesignCredential(ctx, existing); errDel != nil {
				errs = append(errs, errDel.Error())
				continue
			}
			wsRemovedCount++
			removedIDs = append(removedIDs, existing.ID)
		}
		if len(errs) > 0 {
			failed = append(failed, ws.WorkspaceID)
			results = append(results, openDesignConfirmItemResult{
				WorkspaceID: ws.WorkspaceID,
				Action:      "remove",
				AuthID:      lastID,
				Removed:     wsRemovedCount > 0,
				Error:       strings.Join(errs, "; "),
			})
			continue
		}
		results = append(results, openDesignConfirmItemResult{
			WorkspaceID: ws.WorkspaceID,
			Action:      "remove",
			AuthID:      lastID,
			Removed:     wsRemovedCount > 0,
		})
	}

	if len(savedIDs) == 0 && len(removedIDs) == 0 {
		FailOAuthSessionCommit(state, "Failed to update OpenDesign workspaces")
		c.JSON(http.StatusInternalServerError, gin.H{
			"error":                "failed to update OpenDesign workspaces",
			"results":              results,
			"failed_workspace_ids": failed,
		})
		return
	}
	primaryAuthID := ""
	if len(savedIDs) > 0 {
		primaryAuthID = savedIDs[0]
	}
	CompleteOAuthSessionWithAuth(state, primaryAuthID)
	resp := gin.H{
		"status":        "ok",
		"saved":         savedIDs,
		"removed":       removedIDs,
		"count":         len(savedIDs),
		"removed_count": len(removedIDs),
		"results":       results,
	}
	if len(failed) > 0 {
		resp["failed_workspace_ids"] = failed
	}
	c.JSON(http.StatusOK, resp)
}

// deleteOpenDesignCredential removes a specific matched OpenDesign credential
// by its exact path so nested files never collide with same-basename root files.
func (h *Handler) deleteOpenDesignCredential(ctx context.Context, existing *coreauth.Auth) error {
	if existing == nil {
		return fmt.Errorf("credential is nil")
	}
	targetPath := strings.TrimSpace(authAttribute(existing, coreauth.AttributePath))
	if targetPath == "" {
		name := strings.TrimSpace(existing.FileName)
		if name == "" {
			name = strings.TrimSpace(existing.ID)
		}
		if name == "" {
			return fmt.Errorf("credential path is empty")
		}
		targetPath = filepath.Join(h.currentHandlerAuthDir(), name)
	}
	if !filepath.IsAbs(targetPath) {
		if abs, errAbs := filepath.Abs(targetPath); errAbs == nil {
			targetPath = abs
		}
	}
	release := h.beginSIWCFileMutation(ctx, targetPath)
	defer release()
	// Prefer exact-path deletion when supported by the store so concurrent
	// removals or retries of an extensionless legacy path can never fall back
	// to deleting a sibling ".json" file.
	store := h.tokenStoreWithBaseDir()
	if exactDeleter, ok := store.(interface {
		DeleteExact(context.Context, string) error
	}); ok {
		if errDeleteRecord := exactDeleter.DeleteExact(ctx, targetPath); errDeleteRecord != nil {
			return fmt.Errorf("failed to remove record %s: %w", existing.ID, errDeleteRecord)
		}
	} else if errDeleteRecord := h.deleteTokenRecord(ctx, targetPath); errDeleteRecord != nil {
		return fmt.Errorf("failed to remove record %s: %w", existing.ID, errDeleteRecord)
	}
	if errRemove := os.Remove(targetPath); errRemove != nil && !os.IsNotExist(errRemove) {
		return fmt.Errorf("failed to remove %s: %w", existing.ID, errRemove)
	}
	h.removeAuthsForPath(ctx, targetPath, strings.TrimSpace(existing.ID))
	return nil
}

func reuseOpenDesignAuthTarget(record, existing *coreauth.Auth) {
	if record == nil || existing == nil {
		return
	}
	if id := strings.TrimSpace(existing.ID); id != "" {
		record.ID = id
	}
	if fn := strings.TrimSpace(existing.FileName); fn != "" {
		record.FileName = fn
	} else if record.ID != "" {
		record.FileName = filepath.Base(record.ID)
	}
	if record.Attributes == nil {
		record.Attributes = make(map[string]string)
	}
	if path := strings.TrimSpace(authAttribute(existing, coreauth.AttributePath)); path != "" {
		record.Attributes[coreauth.AttributePath] = path
		record.Attributes[coreauth.AttributeSource] = path
	}
}

func buildOpenDesignAuthRecord(token *opendesign.DeviceToken, email, name, userID, runtimeBaseURL, workspaceID, workspaceName, tier string) *coreauth.Auth {
	accountKey := strings.TrimSpace(email)
	if accountKey == "" {
		accountKey = strings.TrimSpace(userID)
	}
	fileName := opendesign.CredentialFileName(accountKey, workspaceID)
	storage := &opendesign.TokenStorage{
		Type:          opendesign.Provider,
		AuthKind:      "oauth",
		RuntimeKey:    token.RuntimeKey,
		ControlKey:    token.ControlKey,
		ControlKeyID:  token.ControlKeyID,
		WorkspaceID:   workspaceID,
		WorkspaceName: workspaceName,
		Email:         email,
		Name:          name,
		UserID:        userID,
		Tier:          tier,
	}
	metadata := map[string]any{
		"type":           opendesign.Provider,
		"auth_kind":      "oauth",
		"runtime_key":    token.RuntimeKey,
		"control_key":    token.ControlKey,
		"control_key_id": token.ControlKeyID,
		"workspace_id":   workspaceID,
		"workspace_name": workspaceName,
		"email":          email,
		"name":           name,
		"user_id":        userID,
		"tier":           tier,
	}
	attrs := map[string]string{
		"auth_kind":      "oauth",
		"base_url":       runtimeBaseURL,
		"api_key":        token.RuntimeKey,
		"control_key":    token.ControlKey,
		"workspace_id":   workspaceID,
		"workspace_name": workspaceName,
		"tier":           tier,
	}
	return &coreauth.Auth{
		ID:         fileName,
		Provider:   opendesign.Provider,
		FileName:   fileName,
		Label:      email,
		Storage:    storage,
		Metadata:   metadata,
		Attributes: attrs,
	}
}

// existingOpenDesignAuthsForAccount groups existing OpenDesign credentials by
// workspace_id, restricted to credentials owned by the same OpenDesign account
// (matching user_id when present on both, otherwise matching email).
func (h *Handler) existingOpenDesignAuthsForAccount(email, userID string) map[string][]*coreauth.Auth {
	existing := make(map[string][]*coreauth.Auth)
	if h == nil || h.authManager == nil {
		return existing
	}
	wantEmail := strings.TrimSpace(email)
	wantUserID := strings.TrimSpace(userID)
	if wantEmail == "" && wantUserID == "" {
		return existing
	}
	for _, a := range h.authManager.List() {
		if a == nil || !strings.EqualFold(strings.TrimSpace(a.Provider), opendesign.Provider) {
			continue
		}
		if !openDesignAuthMatchesAccount(a, wantEmail, wantUserID) {
			continue
		}
		if wsID := openDesignAuthField(a, "workspace_id"); wsID != "" {
			existing[wsID] = append(existing[wsID], a)
		}
	}
	return existing
}

func openDesignAuthMatchesAccount(a *coreauth.Auth, wantEmail, wantUserID string) bool {
	existingUserID := openDesignAuthField(a, "user_id")
	if wantUserID != "" && existingUserID != "" {
		return strings.EqualFold(existingUserID, wantUserID)
	}
	existingEmail := openDesignAuthField(a, "email")
	if existingEmail == "" && a != nil {
		existingEmail = strings.TrimSpace(a.Label)
	}
	if wantEmail != "" && existingEmail != "" {
		return strings.EqualFold(existingEmail, wantEmail)
	}
	return false
}

func openDesignAuthField(a *coreauth.Auth, key string) string {
	if a == nil {
		return ""
	}
	if a.Attributes != nil {
		if v := strings.TrimSpace(a.Attributes[key]); v != "" {
			return v
		}
	}
	if a.Metadata != nil {
		if v, ok := a.Metadata[key].(string); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
