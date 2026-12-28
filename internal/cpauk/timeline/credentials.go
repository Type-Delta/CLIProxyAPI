package timeline

import (
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"slices"
	"time"
)

// Credential is the part of an auth manager entry needed to track changes.
// Key is local to the input snapshot; ID is the public analytics identifier.
type Credential struct {
	Key      string `json:"-"`
	ID       string `json:"id,omitempty"`
	Label    string `json:"label,omitempty"`
	Provider string `json:"provider"`
	Disabled bool   `json:"disabled,omitempty"`
}

type pendingCredential struct {
	since   time.Time
	noticed bool
}

func (s *Service) checkCredentials(now time.Time) error {
	if s.options.Credentials == nil || s.run.Started.IsZero() || now.Sub(s.run.Started) < 2*time.Minute {
		return nil
	}
	credentials := s.options.Credentials()
	if credentials == nil {
		s.lastCredentialCheck = time.Time{}
		clear(s.credentialChanges)
		return nil
	}
	current := make(map[string]Credential, len(credentials))
	storeID := s.options.StoreCredentialID()
	for _, credential := range credentials {
		if credential.Key == "" {
			continue
		}
		digest := sha256.Sum256([]byte(credential.Key))
		key := hex.EncodeToString(digest[:])
		credential.Key = ""
		if !storeID {
			credential.ID, credential.Label = "", ""
		}
		current[key] = credential
	}
	var previous map[string]Credential
	found, err := s.journal.LoadState("credentials", &previous)
	if err != nil {
		return err
	}
	firstCheck := s.lastCredentialCheck.IsZero()
	s.lastCredentialCheck = now
	if !found {
		if err := s.journal.SaveState("credentials", current); err != nil {
			return err
		}
	}
	if s.coverage["credentials"].IsZero() {
		s.coverage["credentials"] = now
		if err := s.journal.SaveState("coverage", s.coverage); err != nil {
			delete(s.coverage, "credentials")
			return err
		}
	}
	if !found {
		return nil
	}
	next := maps.Clone(previous)
	if next == nil {
		next = make(map[string]Credential)
	}
	type group struct {
		provider string
		kind     Kind
	}
	grouped := make(map[group]Event)
	add := func(kind Kind, credential Credential, noticed bool) {
		key := group{credential.Provider, kind}
		event, exists := grouped[key]
		if !exists {
			titles := map[Kind]string{
				KindCredentialAdded: "Credential added", KindCredentialRemoved: "Credential removed",
				KindCredentialDisabled: "Credential disabled", KindCredentialEnabled: "Credential enabled",
			}
			event = automatic(kind, now, titles[kind])
			event.Stats = map[string]float64{}
			if credential.Provider != "" {
				event.Subject.Providers = []string{credential.Provider}
			}
			if storeID {
				event.Subject.CredentialID, event.Subject.CredentialLabel = credential.ID, credential.Label
			}
		} else {
			// Multiple credentials share a single subject with no unique ID.
			event.Subject.CredentialID, event.Subject.CredentialLabel = "", ""
		}
		if noticed {
			event.Precision = PrecisionNoticed
		}
		event.Stats["count"]++
		grouped[key] = event
	}
	for key, old := range previous {
		if actual, present := current[key]; present {
			delete(s.credentialChanges, key)
			if actual.Disabled != old.Disabled {
				kind := KindCredentialEnabled
				if actual.Disabled {
					kind = KindCredentialDisabled
				}
				add(kind, actual, firstCheck)
			}
			next[key] = actual
			continue
		}
		if !storeID {
			old.ID, old.Label = "", ""
			next[key] = old
		}
		pending, exists := s.credentialChanges[key]
		if !exists {
			pending = pendingCredential{now, firstCheck}
			s.credentialChanges[key] = pending
		}
		if now.Sub(pending.since) >= 3*time.Minute {
			add(KindCredentialRemoved, old, pending.noticed)
			delete(next, key)
		}
	}
	for key, credential := range current {
		if _, present := previous[key]; present {
			continue
		}
		pending, exists := s.credentialChanges[key]
		if !exists {
			pending = pendingCredential{now, firstCheck}
			s.credentialChanges[key] = pending
		}
		if now.Sub(pending.since) >= time.Minute {
			add(KindCredentialAdded, credential, pending.noticed)
			next[key] = credential
		}
	}
	for key := range s.credentialChanges {
		_, was := previous[key]
		_, is := current[key]
		if was == is {
			delete(s.credentialChanges, key)
		}
	}
	if maps.Equal(previous, next) {
		return nil
	}
	if err := s.journal.update(slices.Collect(maps.Values(grouped)), nil, false, "credentials", next); err != nil {
		return err
	}
	for key := range s.credentialChanges {
		_, saved := next[key]
		_, actual := current[key]
		if saved == actual {
			delete(s.credentialChanges, key)
		}
	}
	return nil
}
