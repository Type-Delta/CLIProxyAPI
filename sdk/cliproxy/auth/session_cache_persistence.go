package auth

import (
	"math"
	"sort"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/kvstore"
	log "github.com/sirupsen/logrus"
)

type persistentSessionEntry struct {
	AuthID               string            `json:"auth_id"`
	Aliases              []string          `json:"aliases"`
	SessionID            string            `json:"session_id"`
	CallerScope          string            `json:"caller_scope"`
	AliasSessionIDs      []string          `json:"alias_session_ids,omitempty"`
	AffinityOnlyAliases  []string          `json:"affinity_only_aliases,omitempty"`
	AliasKeySessionIDs   map[string]string `json:"alias_key_session_ids,omitempty"`
	PrimaryKeySessionIDs map[string]string `json:"primary_key_session_ids,omitempty"`
	Provider             string            `json:"provider"`
	Sequence             uint64            `json:"sequence"`
	BoundAt              int64             `json:"bound_at"`
	RequestID            string            `json:"request_id"`
	CrossAccount         bool              `json:"cross_account,omitempty"`
	Recency              uint64            `json:"recency"`
}

func persistentStringSlice(value ojson.Result) []string {
	items := value.Array()
	if len(items) == 0 {
		return nil
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		if item.Type == ojson.String && strings.TrimSpace(item.String()) != "" {
			out = append(out, item.String())
		}
	}
	return out
}

func persistentStringSet(value ojson.Result) map[string]struct{} {
	items := persistentStringSlice(value)
	if len(items) == 0 {
		return nil
	}
	out := make(map[string]struct{}, len(items))
	for _, item := range items {
		out[item] = struct{}{}
	}
	return out
}

func persistentStringMap(value ojson.Result) map[string]string {
	items := value.Map()
	if len(items) == 0 {
		return nil
	}
	out := make(map[string]string, len(items))
	for key, item := range items {
		if item.Type != ojson.String || strings.TrimSpace(item.String()) == "" {
			continue
		}
		out[key] = item.String()
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func persistentStringKeys(values map[string]struct{}) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	for value := range values {
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func (c *SessionCache) preparePersistence() {
	if !c.persistent {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	defer func() { c.persistence.Flush() }()
	c.ensureInitializedLocked()
}

func (c *SessionCache) restorePersistenceLocked() {
	if !c.persistent || c.persistenceStopped {
		return
	}
	if c.persistence != nil {
		if c.persistence.Current() {
			return
		}
		c.persistence = nil
		c.entries = make(map[string]sessionEntry)
		c.groups = make(map[string]sessionEntry)
		c.sessionGroups = make(map[string]map[string]struct{})
		c.evictionOrder.Init()
		clear(c.evictionElements)
	}
	prefix := c.persistencePrefix
	if prefix == "" {
		prefix = "routing:session-affinity:v1:"
	}
	store, entries, errOpen := kvstore.OpenPersistentMap(prefix, c.maxEntries, 64<<20)
	if errOpen != nil {
		log.WithError(errOpen).Warn("failed to restore session affinity")
		return
	}
	if store == nil {
		return
	}
	now := time.Now()
	var restored []sessionEntry
	for _, item := range entries {
		root := ojson.GetBytes(item.Value, "entry")
		entry := sessionEntry{authID: root.Get("auth_id").String(), expiresAt: item.ExpiresAt, recency: root.Get("recency").Uint()}
		for _, alias := range root.Get("aliases").Array() {
			if alias.Type == ojson.String && strings.TrimSpace(alias.String()) != "" {
				entry.aliases = append(entry.aliases, alias.String())
			}
		}
		if entry.authID == "" || len(entry.aliases) == 0 || len(entry.aliases) > maxStableSessionAliases+1 || kvstore.HashKeyPart(entry.aliases[0]) != item.Key || !c.liveAt(now, entry.expiresAt) {
			continue
		}
		if c.noTTL {
			entry.expiresAt = time.Time{}
		} else if limit := now.Add(c.ttl); entry.expiresAt.After(limit) {
			entry.expiresAt = limit
		}
		callerScopeNode := root.Get("caller_scope")
		entry.binding = sessionBinding{
			callerScope:          callerScopeNode.String(),
			legacyMissingScope:   !callerScopeNode.Exists(),
			sessionID:            root.Get("session_id").String(),
			aliasSessionIDs:      persistentStringSlice(root.Get("alias_session_ids")),
			affinityOnlyAliases:  persistentStringSet(root.Get("affinity_only_aliases")),
			aliasKeySessionIDs:   persistentStringMap(root.Get("alias_key_session_ids")),
			primaryKeySessionIDs: persistentStringMap(root.Get("primary_key_session_ids")),
			provider:             root.Get("provider").String(),
			sequence:             root.Get("sequence").Uint(),
			requestID:            root.Get("request_id").String(),
		}
		entry.crossAccount = root.Get("cross_account").Bool()
		if boundAt := root.Get("bound_at").Int(); boundAt != 0 {
			entry.binding.boundAt = time.Unix(0, boundAt)
		}
		restored = append(restored, entry)
		if entry.recency > c.accessSequence {
			c.accessSequence = entry.recency
		}
	}
	sort.Slice(restored, func(i, j int) bool { return restored[i].recency < restored[j].recency })
	c.persistence = store
	for _, entry := range restored {
		c.replaceAliasGroupsWithStateLocked(entry.authID, entry.expiresAt, entry.aliases, entry.binding, entry.crossAccount)
		if entry.binding.sequence > c.bindingSequence {
			c.bindingSequence = entry.binding.sequence
		}
	}
}

func (c *SessionCache) persistEntryLocked(entry sessionEntry) {
	if c.persistence == nil || !sameSessionEntryGroup(c.groups[entry.aliases[0]], entry) {
		return
	}
	value := persistentSessionEntry{
		AuthID: entry.authID, Aliases: entry.aliases, SessionID: entry.binding.sessionID,
		CallerScope: entry.binding.callerScope, AliasSessionIDs: entry.binding.aliasSessionIDs,
		AffinityOnlyAliases: persistentStringKeys(entry.binding.affinityOnlyAliases),
		AliasKeySessionIDs:  entry.binding.aliasKeySessionIDs, PrimaryKeySessionIDs: entry.binding.primaryKeySessionIDs,
		Provider: entry.binding.provider, Sequence: entry.binding.sequence, RequestID: entry.binding.requestID,
		CrossAccount: entry.crossAccount, Recency: entry.recency,
	}
	if !entry.binding.boundAt.IsZero() {
		value.BoundAt = entry.binding.boundAt.UnixNano()
	}
	doc := ojson.NewDocString(`{}`)
	if errSet := doc.Set("entry", value); errSet != nil {
		log.WithError(errSet).Warn("failed to encode session affinity")
		return
	}
	expiresAt := entry.expiresAt
	if expiresAt.IsZero() {
		// Permanent (no-TTL) bindings use the latest expiry the store can encode;
		// a zero expiry would be written as already expired.
		expiresAt = time.Unix(0, math.MaxInt64)
	}
	c.persistence.Set(kvstore.HashKeyPart(entry.aliases[0]), doc.Bytes(), expiresAt)
}
