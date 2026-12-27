package auth

import (
	"slices"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/routing"
)

// ClientKeyRule rejects credentials for requests made with one client key. Unlike
// a custom rule, which only wants credentials, a rejection cannot be overridden.
type ClientKeyRule struct {
	// Builtin, Name and Condition describe the rule in routing traces.
	Builtin   string
	Name      string
	Condition string
	// Rejects gets a credential's scheduling provider and ID. It runs during
	// selection with manager locks held, so it must be fast and must not call back
	// into the manager.
	Rejects func(provider, credentialID string) bool
}

// SchedulingProvider names the provider selection groups the credential under.
func (a *Auth) SchedulingProvider() string {
	return canonicalSchedulingProvider(executorKeyFromAuth(a))
}

func (r *ClientKeyRule) rejects(auth *Auth) bool {
	return r != nil && r.Rejects(auth.SchedulingProvider(), auth.ID)
}

type clientKeyRuleSource struct {
	keyID   string
	current func(model string) *ClientKeyRule
}

// SetClientKeyRule applies the rule current returns to requests made with the client
// key keyID. Other keys are unaffected. current runs for every selection with the model
// the client asked for, and returns nil when nothing is rejected. A nil current removes
// the rule.
func (m *Manager) SetClientKeyRule(keyID string, current func(model string) *ClientKeyRule) {
	if m == nil {
		return
	}
	keyID = strings.ToLower(strings.TrimSpace(keyID))
	if keyID == "" || current == nil {
		m.clientKeyRules.Store(nil)
		return
	}
	m.clientKeyRules.Store(&clientKeyRuleSource{keyID: keyID, current: current})
}

func (m *Manager) clientKeyRule(keyID, model string) *ClientKeyRule {
	if !m.hasClientKeyRule(keyID) {
		return nil
	}
	if source := m.clientKeyRules.Load(); source != nil {
		return source.current(model)
	}
	return nil
}

func (m *Manager) hasClientKeyRule(keyID string) bool {
	if m == nil || keyID == "" {
		return false
	}
	source := m.clientKeyRules.Load()
	return source != nil && source.keyID == keyID
}

// addClientKeyRule records the client key's rule and the candidates it rejects as the
// last, strongest entry of the trace's rules.
func (c *routingCapture) addClientKeyRule() {
	rule := c.eligibility.keyRule
	if rule == nil || len(c.keyRejects) == 0 {
		return
	}
	step := routing.RulesStep{Applied: -1, Matched: []routing.RuleTrace{}, Pool: []int{}}
	if c.trace.Rules != nil {
		step = *c.trace.Rules
	}
	step.Matched = append(slices.Clone(step.Matched), routing.RuleTrace{Index: -1, Builtin: rule.Builtin, Name: rule.Name,
		Condition: rule.Condition, Targets: []int{}, Rejects: c.keyRejects, Status: routing.RuleApplied})
	c.trace.Rules = &step
}
