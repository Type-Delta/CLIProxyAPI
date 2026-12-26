package auth

import (
	"context"
	"net/http"
	"sort"
	"strings"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/routing"
	cliproxysession "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/session"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

// DryRunProjection carries the routing trace and any predicted local selection error.
type DryRunProjection struct {
	Trace     *routing.Trace
	Model     string
	Providers []string
	Error     error
}

// DryRunRoute evaluates a hypothetical request without advancing routing state.
func (m *Manager) DryRunRoute(ctx context.Context, req routing.DryRunRequest) (*routing.Trace, error) {
	projection, err := m.DryRunRouteWithProjection(ctx, req)
	if err != nil {
		return nil, err
	}
	return projection.Trace, nil
}

// DryRunRouteWithProjection predicts the local routing outcome without advancing state.
func (m *Manager) DryRunRouteWithProjection(ctx context.Context, req routing.DryRunRequest) (*DryRunProjection, error) {
	if err := req.ValidateSourceFormat(); err != nil {
		return nil, err
	}
	if req.DownstreamWebsocket {
		ctx = cliproxyexecutor.WithDownstreamWebsocket(ctx)
	}
	if m.HomeEnabled() {
		return &DryRunProjection{Trace: &routing.Trace{Version: routing.TraceVersion, Mode: routing.ModeDryRun, DecidedBy: routing.DecidedByHome, Pick: -1, Candidates: []routing.Candidate{}}}, nil
	}
	model := strings.TrimSpace(req.Model)
	initial := thinking.ParseSuffix(model)
	if strings.EqualFold(initial.ModelName, "auto") {
		model = util.ResolveAutoModel(initial.ModelName)
		if initial.HasSuffix {
			model += "(" + initial.RawSuffix + ")"
		}
	} else {
		model = util.ResolveAutoModel(model)
	}
	parsed := thinking.ParseSuffix(model)
	providers := util.GetProviderName(strings.TrimSpace(parsed.ModelName))
	if len(providers) == 0 && parsed.ModelName != model {
		providers = util.GetProviderName(model)
	}
	providers = m.normalizeProviders(providers)
	headers := req.Headers.Clone()
	if headers == nil {
		headers = make(http.Header)
	}
	metadata := map[string]any{cliproxyexecutor.RequestedModelMetadataKey: req.Model, cliproxyexecutor.ClientKeyIDMetadataKey: req.KeyID}
	if cfg, ok := m.runtimeConfig.Load().(*internalconfig.Config); ok && cfg != nil && req.KeyID != "" {
		for _, key := range cfg.APIKeys {
			if internalconfig.APIKeyID(key.Key) == req.KeyID {
				metadata[cliproxyexecutor.CallerScopeMetadataKey] = cliproxysession.CallerScope(key.Key)
				break
			}
		}
	}
	primaryID, fallbackID := extractExplicitSessionIDs(headers, nil, metadata)
	if primaryID == "" && strings.TrimSpace(req.SessionID) != "" {
		headers.Set("X-Session-ID", req.SessionID)
		primaryID, fallbackID = extractExplicitSessionIDs(headers, nil, metadata)
	}
	sourceFormat := sdktranslator.FromString(strings.ToLower(strings.TrimSpace(req.SourceFormat)))
	if strings.EqualFold(sourceFormat.String(), "openai-image") {
		metadata[cliproxyexecutor.RequireImageGenerationMetadataKey] = true
	}
	opts := cliproxyexecutor.Options{Headers: headers, Metadata: metadata, SourceFormat: sourceFormat}
	ctx = WithCodexClientRequest(ctx, isOpenAIImageExecutionOptions(opts) || IsCodexClientRequest(ctx, opts.Headers))
	ctx, _ = routing.WithTraceHolder(ctx)
	ctx, capture := m.beginRoutingCapture(ctx, providers, model, opts, nil)
	trace := capture.trace
	trace.Mode = routing.ModeDryRun
	projection := &DryRunProjection{Trace: trace, Model: model, Providers: providers}
	m.mu.RLock()
	selector := m.selector
	strategyModel := selectionArgForSelector(selector, model)
	eligible := make([]*Auth, 0, len(trace.Candidates))
	var affinityCandidates []*Auth
	affinity, affinityEnabled := selector.(*SessionAffinitySelector)
	eligibility := m.eligibilityForRequest(ctx, opts, model)
	for _, c := range trace.Candidates {
		a := m.auths[c.ID]
		if a == nil {
			continue
		}
		if c.Gate == "" {
			if _, ok := m.executorLocked(executorKeyFromAuth(a)); ok {
				eligible = append(eligible, a.Clone())
			} else {
				trace.Candidates[capture.indexes[a.ID]].Gate = routing.GatePolicy
			}
		}
		if affinityEnabled && (affinity.rebindOnQuotaOnly || affinity.rebindNeverForModel(model)) && !a.Disabled && eligibility.allows(a, model) &&
			(strings.TrimSpace(model) == "" || m.authSupportsRouteModel(registry.GetGlobalRegistry(), a, model)) {
			if _, ok := m.executorLocked(executorKeyFromAuth(a)); ok {
				affinityCandidates = append(affinityCandidates, a.Clone())
			}
		}
	}
	m.mu.RUnlock()
	provider := "mixed"
	if len(providers) == 1 {
		provider = providers[0]
	}
	agProviders, _ := antigravityAffinityProviders(provider, eligible)
	rules := req.Rules
	if rules == nil {
		rules = m.compiledRoutingRules()
	}
	if rules != nil && rules.Len() > 0 {
		clientType := req.ClientType
		if clientType == "" {
			if info, ok := cliproxysession.ExtractSessionInfo(headers, nil, metadata); ok {
				clientType = info.ClientType
			}
		}
		attrs := routing.RequestAttrs{Model: req.Model, KeyID: req.KeyID, ClientType: clientType, Headers: headers}
		ctx = context.WithValue(ctx, routingPoolKey{}, &routingPool{decide: rules.Decide, attrs: attrs})
	}
	var heldBinding string
	var refusedBinding *Error
	keptPick := -1
	absoluteKey, absoluteFallbackKey := "", ""
	if affinityEnabled {
		absoluteKey, absoluteFallbackKey = affinity.absoluteKeys(provider, selectionArgForSelector(affinity, model), opts)
		if provider == "mixed" {
			absoluteKey, absoluteFallbackKey = affinity.boundMixedAbsoluteKeys(selectionArgForSelector(affinity, model), opts)
		}
	}
	if absoluteKey != "" {
		// ASA replaces custom rules and regular affinity; only target credentials can serve.
		captureAbsoluteAffinity(ctx)
		ctx = context.WithValue(ctx, routingPoolKey{}, (*routingPool)(nil))
		rules = nil
		targets := make([]*Auth, 0, len(eligible))
		for _, a := range eligible {
			if isAbsoluteAffinityTarget(a, affinity.absoluteTargets) {
				targets = append(targets, a)
			}
		}
		eligible = targets
		if authID, boundKey, ok := affinity.lookupAbsolute(absoluteKey, absoluteFallbackKey); ok {
			captureAffinityBinding(ctx, affinity.absoluteCache, boundKey)
			for _, a := range eligible {
				if a.ID == authID {
					captureAffinity(ctx, routing.AffinityKept, a.ID)
					keptPick = capture.indexes[a.ID]
				}
			}
			if keptPick < 0 {
				captureAffinity(ctx, routing.AffinityRefused, authID)
				m.mu.RLock()
				_, exists := m.auths[authID]
				m.mu.RUnlock()
				refusedBinding = absoluteAffinityUnavailableError(authID, !exists, nil)
			}
		} else {
			captureAffinity(ctx, routing.AffinityNew, "")
			if len(eligible) == 0 {
				refusedBinding = absoluteAffinityNoTargetError(provider)
			}
		}
	}
	if affinityEnabled {
		selector = affinity.fallback
		preserveCtx := selectorContextForAvailableAuths(ctx, affinity, model)
		transientIDs := m.transientlyUnavailableSessionAffinityAuthIDs(ctx, affinity, affinityCandidates, model, opts, time.Now())
		preserveCtx = withSessionAffinityTransientAuthIDs(preserveCtx, transientIDs)
		if primaryID != "" && absoluteKey == "" && !affinity.absoluteOnly {
			trace.Affinity.State = routing.AffinityNew
			primaryID = cliproxysession.BoundSessionIdentity(primaryID)
			fallbackID = cliproxysession.BoundSessionIdentity(fallbackID)
			callerScope := sessionMetadataString(metadata, cliproxyexecutor.CallerScopeMetadataKey)
			identities := []string{primaryID}
			if fallbackID != "" && fallbackID != primaryID {
				identities = append(identities, fallbackID)
			}
			isFork, _ := metadata[cliproxyexecutor.IsForkMetadataKey].(bool)
			isSubagent := !isFork && isSubagentSession(primaryID, fallbackID)
			for _, identity := range identities {
				if identity != primaryID && isSubagent && !affinity.subagentAffinity {
					continue
				}
				key := sessionAffinityCacheKey(provider, identity, canonicalModelKey(selectionArgForSelector(affinity, model)), callerScope)
				_, _, entryAuthID, _, entryCrossAccount, found := affinity.explicitAffinityBinding(identity, key, callerScope, agProviders, false, affinity.hasPerModelRebindNever())
				if !found {
					continue
				}
				captureAffinityBinding(ctx, affinity.cache, key)
				captureAffinity(ctx, routing.AffinityBroken, entryAuthID)
				for _, a := range eligible {
					if a.ID == entryAuthID {
						captureAffinity(ctx, routing.AffinityKept, a.ID)
						captureAffinityRules(ctx, eligible)
						keptPick = capture.indexes[a.ID]
					}
				}
				if keptPick >= 0 {
					break
				}
				if affinity.rebindNeverForModel(model) && (identity == primaryID || (!isSubagent && !isFork)) {
					refusedBinding = affinity.unavailableBoundAuthError(preserveCtx, affinityCandidates, model, opts, entryAuthID, time.Now())
					break
				}
				if (identity == primaryID || (!isSubagent && !isFork)) && affinity.shouldPreserveBindingWhenUnavailable(preserveCtx, affinityCandidates, model, opts, entryAuthID, time.Now()) {
					heldBinding = entryAuthID
					break
				}
				if entryCrossAccount {
					metadata[cliproxyexecutor.CrossAccountFailoverMetadataKey] = true
				}
				// Real selection reselects immediately when the primary binding is blocked.
				if identity == primaryID {
					break
				}
			}
		}
	}
	if refusedBinding != nil {
		trace.Error = "no_eligible"
		projection.Error = refusedBinding
		return projection, nil
	}
	keptRules := trace.Rules
	if rules != nil && rules.Len() > 0 {
		eligible = narrowRoutingPool(ctx, eligible)
	}
	if keptPick >= 0 {
		trace.Rules = keptRules
	}

	legacy := affinityEnabled || (rules != nil && rules.Len() > 0)
	for _, a := range eligible {
		if m.routeAwareSelectionRequired(a, model) || requestAwareCredSelectionRequired(ctx, a, opts.Headers) {
			legacy = true
			break
		}
	}
	preferWS := cliproxyexecutor.DownstreamWebsocket(ctx) && len(providers) == 1 && providerPrefersWebsocketTransport(provider)
	tierCandidates := eligible
	if preferWS && !legacy && m.useSchedulerFastPath(capture.eligibility.clientKeyID) {
		tierCandidates = preferWebsocketAuths(ctx, provider, tierCandidates)
	}
	tier := routingStrategyAuths(ctx, tierCandidates)
	if preferWS {
		if _, weighted := selector.(*WeightedRoundRobinSelector); weighted {
			tier = preferWebsocketAuths(ctx, provider, tier)
		} else {
			tier = preferCodexWebsocketAuths(ctx, provider, tier)
		}
	}
	if len(tier) == 0 {
		if keptPick >= 0 {
			trace.Pick = keptPick
			trace.PickPredicted = true
			trace.DecidedBy = routing.DecidedByAffinity
		} else {
			trace.Error = "no_eligible"
			if len(providers) > 0 {
				projection.Error = m.dryRunSelectionError(ctx, trace, providers, model, opts, legacy)
			}
		}
		return projection, nil
	}
	if heldBinding != "" {
		captureAffinity(ctx, routing.AffinityHeld, heldBinding)
	}
	captureRoutingTier(ctx, tier)
	sort.Slice(tier, func(i, j int) bool { return tier[i].ID < tier[j].ID })
	trace.DecidedBy = routing.DecidedByStrategy
	if m.hasPluginScheduler() {
		if keptPick >= 0 {
			trace.Pick = keptPick
			trace.PickPredicted = true
			trace.DecidedBy = routing.DecidedByAffinity
		}
		return projection, nil
	}
	strategyProvider := provider
	if _, weighted := selector.(*WeightedRoundRobinSelector); weighted {
		// Execute, ExecuteStream, and ExecuteCount use the mixed WRR namespace
		// even with one provider or an affinity wrapper.
		strategyProvider = "mixed"
	}
	step, sim := m.dryRunStrategy(ctx, capture, selector, tier, providers, strategyProvider, model, strategyModel, legacy, preferWS)
	trace.StrategyStep = step
	if step != nil {
		for range 10 {
			if a := sim.next(); a != nil {
				step.Next = append(step.Next, capture.candidateIndex(a))
			}
		}
		if len(step.Next) > 0 {
			step.Wanted = step.Next[0]
			trace.Pick = step.Wanted
			trace.PickPredicted = true
		}
		if step.Fallback == "missing_recovery_data" {
			step.Fallback = routing.FallbackMissingRecoveryDataRefreshPending
			trace.PickPredicted = false
		}
	}
	if keptPick >= 0 {
		trace.Pick = keptPick
		trace.PickPredicted = true
		trace.DecidedBy = routing.DecidedByAffinity
	} else if affinityEnabled && provider == "mixed" && absoluteKey == "" && trace.Pick >= 0 {
		// An unbound mixed-provider session gains an ASA binding only when the pick is a target.
		for _, a := range tier {
			if a.ID != trace.Candidates[trace.Pick].ID || !isAbsoluteAffinityTarget(a, affinity.absoluteTargets) {
				continue
			}
			_, targetProvider, _ := strings.Cut(absoluteAffinityTargetKey(a), "-")
			if key, _ := affinity.absoluteKeys(targetProvider, selectionArgForSelector(affinity, model), opts); key != "" {
				captureAbsoluteAffinity(ctx)
				if trace.Affinity.State != routing.AffinityKept {
					captureAffinity(ctx, routing.AffinityNew, "")
				}
			}
		}
	}
	return projection, nil
}

// dryRunSelectionError uses the same availability and terminal error builders as live selection.
func (m *Manager) dryRunSelectionError(ctx context.Context, trace *routing.Trace, providers []string, model string, opts cliproxyexecutor.Options, legacy bool) error {
	legacy = legacy || m.hasPluginScheduler() || isQuotaRecoverySelector(m.Selector()) || !m.useSchedulerFastPath(quotaReserveKeyIDFromMetadata(opts.Metadata))
	eligibility := m.eligibilityForRequest(ctx, opts, model)
	m.mu.RLock()
	selector := m.selector
	reg := registry.GetGlobalRegistry()
	candidates := make([]*Auth, 0, len(trace.Candidates))
	executorProviders := make([]string, 0, len(providers))
	for _, provider := range providers {
		key := canonicalSchedulingProvider(provider)
		if _, ok := m.executorLocked(key); ok {
			executorProviders = append(executorProviders, key)
		}
	}
	for _, candidate := range trace.Candidates {
		a := m.auths[candidate.ID]
		if a == nil || a.Disabled || !eligibility.allows(a, model) {
			continue
		}
		if _, ok := m.executorLocked(executorKeyFromAuth(a)); !ok {
			continue
		}
		if m.routeAwareSelectionRequired(a, model) || requestAwareCredSelectionRequired(ctx, a, opts.Headers) {
			legacy = true
		}
		if m.authSupportsRouteModel(reg, a, model) {
			candidates = append(candidates, a)
		}
	}

	now := time.Now()
	var selectionErr error
	switch {
	case len(candidates) == 0:
		selectionErr = &Error{Code: "auth_not_found", Message: "no auth available"}
	case legacy:
		provider := "mixed"
		if _, bareWeighted := selector.(*WeightedRoundRobinSelector); !bareWeighted && len(providers) == 1 {
			provider = canonicalSchedulingProvider(providers[0])
		}
		_, _, selectionErr = m.availableAuthsForSelector(ctx, selector, candidates, provider, model, now, false, opts.Headers)
	default:
		// The scheduler may synthesize a different error for mixed providers.
		// Run its availability check on a private index.
		local := newAuthScheduler(selector)
		local.weightedSelector = nil
		local.rebuild(candidates)
		_, _, selectionErr = local.pickMixed(context.Background(), executorProviders, model, opts, nil)
	}
	m.mu.RUnlock()
	return m.annotatePoolCooldownTerminalErrorAt(ctx, providers, model, opts, selectionErr, time.Time{}, now)
}

func (m *Manager) dryRunStrategy(ctx context.Context, c *routingCapture, selector Selector, tier []*Auth, providers []string, provider, model, strategyModel string, legacy, preferWS bool) (*routing.StrategyStep, *strategySimulation) {
	if weighted, ok := selector.(*WeightedRoundRobinSelector); ok {
		transport := ""
		if preferWS {
			transport = "http"
			if authWebsocketsEnabled(tier[0]) {
				transport = "ws"
			}
		}
		return weighted.weightedStrategySimulation(c, ruleStrategyKey(ctx, provider+":"+canonicalModelLookupKey(model)), authPriority(tier[0]), transport, tier)
	}
	if !legacy && m.useSchedulerFastPath(c.eligibility.clientKeyID) && m.scheduler != nil {
		// Build ready views privately, including deadlines that have expired since the
		// live shard was last visited. Copy only cursor state from the live scheduler.
		local := newAuthScheduler(selector)
		local.rebuild(tier)
		normalized := normalizeProviderKeys(providers)
		shards := make([]*modelScheduler, len(normalized))
		m.scheduler.mu.Lock()
		defer m.scheduler.mu.Unlock()
		key := canonicalModelLookupKey(model)
		for i, p := range normalized {
			if ps := local.providers[p]; ps != nil {
				shards[i] = ps.ensureModelLocked(key, time.Now())
				if live := m.scheduler.providers[p]; live != nil {
					if shard := live.modelShards[key]; shard != nil {
						for priority, bucket := range shards[i].readyByPriority {
							if old := shard.readyByPriority[priority]; old != nil {
								restoreReadyViewCursors(&bucket.all, snapshotReadyViewCursors(old.all))
								restoreReadyViewCursors(&bucket.ws, snapshotReadyViewCursors(old.ws))
							}
						}
					}
				}
			}
		}
		for k, v := range m.scheduler.mixedCursors {
			local.mixedCursors[k] = v
		}
		for k, v := range m.scheduler.mixedWeightedStates {
			cp := cloneSmoothState(v)
			local.mixedWeightedStates[k] = &cp
		}
		predicate := scheduledAuthPredicate(authSelectionEligibility{}, model, nil, "", local.strategy == schedulerStrategyWeightedRoundRobin)
		return local.scheduledStrategySimulation(c, shards, preferWS, authPriority(tier[0]), predicate, local.strategy, normalized, model)
	}
	last := ""
	var state smoothWeightedState
	halfLife := time.Duration(0)
	key := ruleStrategyKey(ctx, provider+":"+canonicalModelLookupKey(strategyModel))
	switch s := selector.(type) {
	case *RoundRobinSelector:
		s.mu.Lock()
		last = s.lastPicked[key]
		s.mu.Unlock()
	case *GreedySoonestRecoverySelector:
		halfLife = s.recoveryHalfLife()
		key = ruleStrategyKey(ctx, strings.ToLower(strings.TrimSpace(provider))+":"+canonicalModelKey(strategyModel))
		s.mu.Lock()
		state = cloneSmoothState(s.states[key])
		fallback := s.fallback
		s.mu.Unlock()
		if fallback != nil {
			fallback.mu.Lock()
			last = fallback.lastPicked[ruleStrategyKey(ctx, provider+":"+canonicalModelLookupKey(strategyModel))]
			fallback.mu.Unlock()
		}
	case *FillFirstSelector:
	default:
		return nil, nil
	}
	return strategyStep(c, c.trace.Strategy, tier, strategyModel, halfLife, last, &state)
}
