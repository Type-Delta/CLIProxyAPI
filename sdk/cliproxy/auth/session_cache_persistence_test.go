package auth

import (
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/kvstore"
)

func TestSessionCacheKVAliasesProvenanceAndInvalidation(t *testing.T) {
	t.Cleanup(func() {
		if errShutdown := kvstore.ShutdownLocal(); errShutdown != nil {
			t.Error(errShutdown)
		}
	})
	if errConfigure := kvstore.ConfigureLocal(true, filepath.Join(t.TempDir(), "kv.db")); errConfigure != nil {
		t.Fatal(errConfigure)
	}
	first := newSessionCache(time.Hour, 8, true)
	t.Cleanup(first.Stop)
	boundAt := time.Now().Add(-time.Minute).Truncate(time.Millisecond)
	first.setAliases("account-b", sessionBinding{sessionID: "parent", provider: "codex", boundAt: boundAt, requestID: "original-request"}, "codex::parent::model-a", "codex::alias::model-a")
	first.setSessionAliases("account-c", "codex", "parent", "codex::parent::model-b")
	first.Touch("codex::parent::model-a", "account-b")

	restored := newSessionCache(time.Hour, 8, true)
	t.Cleanup(restored.Stop)
	if authID, ok := restored.Get("codex::alias::model-a"); !ok || authID != "account-b" {
		t.Fatalf("restored alias = %q, %v", authID, ok)
	}
	if authID, gotTime, requestID, ok := restored.LookupBinding("codex::parent::model-a"); !ok || authID != "account-b" || !gotTime.Equal(boundAt) || requestID != "original-request" {
		t.Fatalf("restored provenance = %q, %v, %q, %v", authID, gotTime, requestID, ok)
	}
	if got := restored.latestSessionAuth("parent", map[string]struct{}{"codex": {}}); got != "account-c" {
		t.Fatalf("TTL refresh changed selection order: %q", got)
	}
	// A late update from the replaced cache must not resurrect an old binding.
	first.Set("late-session", "stale-account")
	restored.InvalidateAuth("account-b")
	afterInvalidation := newSessionCache(time.Hour, 8, true)
	t.Cleanup(afterInvalidation.Stop)
	for _, key := range []string{"codex::parent::model-a", "codex::alias::model-a", "late-session"} {
		if got, ok := afterInvalidation.Get(key); ok {
			t.Fatalf("invalidated/stale binding %q was restored as %q", key, got)
		}
	}
}

func TestSessionCacheKVExpiryAndEviction(t *testing.T) {
	t.Cleanup(func() {
		if errShutdown := kvstore.ShutdownLocal(); errShutdown != nil {
			t.Error(errShutdown)
		}
	})
	if errConfigure := kvstore.ConfigureLocal(true, filepath.Join(t.TempDir(), "kv.db")); errConfigure != nil {
		t.Fatal(errConfigure)
	}
	first := newSessionCache(time.Hour, 2, true)
	t.Cleanup(first.Stop)
	first.Set("oldest", "account-a")
	first.Set("newer", "account-b")
	first.GetAndRefresh("oldest")
	first.Set("newest", "account-c")
	first.mu.Lock()
	entry := first.entries["oldest"]
	first.replaceAliasGroupsLocked(entry.authID, time.Now().Add(-time.Minute), entry.aliases, entry.binding, entry)
	first.persistence.Flush()
	first.mu.Unlock()
	restored := newSessionCache(time.Minute, 2, true)
	t.Cleanup(restored.Stop)
	for _, key := range []string{"oldest", "newer"} {
		if got, ok := restored.Get(key); ok {
			t.Fatalf("expired/evicted %q restored as %q", key, got)
		}
	}
	if got, ok := restored.Get("newest"); !ok || got != "account-c" {
		t.Fatalf("live binding not restored: %q, %v", got, ok)
	}
	if expiry := restored.entries["newest"].expiresAt; expiry.After(time.Now().Add(time.Minute)) {
		t.Fatalf("restore ignored shorter TTL: %v", expiry)
	}
}

func TestSessionCacheKVKeepsPermanentBindings(t *testing.T) {
	t.Cleanup(func() {
		if errShutdown := kvstore.ShutdownLocal(); errShutdown != nil {
			t.Error(errShutdown)
		}
	})
	if errConfigure := kvstore.ConfigureLocal(true, filepath.Join(t.TempDir(), "kv.db")); errConfigure != nil {
		t.Fatal(errConfigure)
	}
	const prefix = "routing:absolute-session-affinity:v1:"
	first := newSessionCacheWithPrefix(time.Hour, 8, true, true, prefix)
	t.Cleanup(first.Stop)
	first.SetAliases("account-a", "absolute::antigravity::header:s1::model")

	// A config reload or restart builds a new cache; ASA bindings must survive it and stay permanent.
	restored := newSessionCacheWithPrefix(time.Hour, 8, true, true, prefix)
	t.Cleanup(restored.Stop)
	if authID, ok := restored.Get("absolute::antigravity::header:s1::model"); !ok || authID != "account-a" {
		t.Fatalf("restored permanent binding = %q, %v", authID, ok)
	}
	restored.Touch("absolute::antigravity::header:s1::model", "account-a")
	restored.mu.RLock()
	expiresAt := restored.entries["absolute::antigravity::header:s1::model"].expiresAt
	restored.mu.RUnlock()
	if !expiresAt.IsZero() {
		t.Fatalf("restored permanent binding gained expiry %v", expiresAt)
	}
	again := newSessionCacheWithPrefix(time.Hour, 8, true, true, prefix)
	t.Cleanup(again.Stop)
	if authID, ok := again.Get("absolute::antigravity::header:s1::model"); !ok || authID != "account-a" {
		t.Fatalf("second restore = %q, %v", authID, ok)
	}
}

func TestSessionCacheKVPreservesFullBindingState(t *testing.T) {
	t.Cleanup(func() {
		if errShutdown := kvstore.ShutdownLocal(); errShutdown != nil {
			t.Error(errShutdown)
		}
	})
	if errConfigure := kvstore.ConfigureLocal(true, filepath.Join(t.TempDir(), "kv.db")); errConfigure != nil {
		t.Fatal(errConfigure)
	}
	const prefix = "routing:session-affinity:dl075-full-state:"
	first := newSessionCacheWithPrefix(time.Hour, 8, true, false, prefix)
	t.Cleanup(first.Stop)

	const (
		canonicalKey = "codex::header:canonical::model"
		aliasKey     = "codex::header:alias::model"
		affinityKey  = "codex::header:affinity-only::model"
		fallbackKey  = "codex::session:fallback::model"
	)
	boundAt := time.Now().Add(-time.Minute).Truncate(time.Millisecond)
	binding := sessionBinding{
		callerScope:          "caller-a",
		sessionID:            "header:canonical",
		aliasSessionIDs:      []string{"header:alias", "header:affinity-only"},
		affinityOnlyAliases:  map[string]struct{}{"header:affinity-only": {}},
		aliasKeySessionIDs:   map[string]string{aliasKey: "header:alias", affinityKey: "header:affinity-only"},
		primaryKeySessionIDs: map[string]string{canonicalKey: "header:canonical", fallbackKey: "session:fallback"},
		provider:             "codex",
		boundAt:              boundAt,
		requestID:            "original-request",
	}
	first.setAliasesWithState("account-a", binding, true, canonicalKey, aliasKey, affinityKey, fallbackKey)

	restored := newSessionCacheWithPrefix(time.Hour, 8, true, false, prefix)
	t.Cleanup(restored.Stop)
	canonical, aliases, authID, crossAccount, ok := restored.GetWithBinding(canonicalKey)
	if !ok || authID != "account-a" || canonical != "header:canonical" || !crossAccount || !reflect.DeepEqual(aliases, binding.aliasSessionIDs) {
		t.Fatalf("restored lookup = canonical %q aliases %v auth %q cross-account %v ok %v", canonical, aliases, authID, crossAccount, ok)
	}
	restored.mu.RLock()
	got := restored.entries[canonicalKey]
	restored.mu.RUnlock()
	if got.binding.callerScope != binding.callerScope || got.binding.sessionID != binding.sessionID || got.binding.provider != binding.provider || got.binding.sequence == 0 || !got.binding.boundAt.Equal(boundAt) || got.binding.requestID != binding.requestID || !got.crossAccount {
		t.Fatalf("restored binding provenance = %+v cross-account %v", got.binding, got.crossAccount)
	}
	if !reflect.DeepEqual(got.binding.affinityOnlyAliases, binding.affinityOnlyAliases) || !reflect.DeepEqual(got.binding.aliasKeySessionIDs, binding.aliasKeySessionIDs) || !reflect.DeepEqual(got.binding.primaryKeySessionIDs, binding.primaryKeySessionIDs) {
		t.Fatalf("restored binding maps = affinity-only %v alias-key %v primary-key %v", got.binding.affinityOnlyAliases, got.binding.aliasKeySessionIDs, got.binding.primaryKeySessionIDs)
	}
	if !isBindingAffinityOnlyAlias(&got.binding, "header:affinity-only") || !sessionBindingOwnsIdentity(&got.binding, "header:alias") {
		t.Fatalf("restored alias ownership = %+v", got.binding)
	}
	if authID, gotBoundAt, requestID, found := restored.LookupBinding(canonicalKey); !found || authID != "account-a" || !gotBoundAt.Equal(binding.boundAt) || requestID != binding.requestID {
		t.Fatalf("restored provenance lookup = %q %v %q %v", authID, gotBoundAt, requestID, found)
	}
}
