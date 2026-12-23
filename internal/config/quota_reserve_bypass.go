package config

import "strings"

// QuotaReserveBypassAllowed reports whether keyID may use a credential's
// quota-reserve bypass list. An empty allowlist permits every client key.
// Otherwise an entry must match keyID or the configured label for that key.
func (cfg *Config) QuotaReserveBypassAllowed(keyID string) bool {
	if cfg == nil || len(cfg.QuotaReserveAllowedBypassKeys) == 0 {
		return true
	}
	keyID = strings.TrimSpace(keyID)
	if keyID == "" {
		return false
	}

	for _, allowed := range cfg.QuotaReserveAllowedBypassKeys {
		if strings.EqualFold(strings.TrimSpace(allowed), keyID) {
			return true
		}
	}
	for _, entry := range cfg.APIKeys {
		if !strings.EqualFold(APIKeyID(entry.Key), keyID) || entry.Label == "" {
			continue
		}
		for _, allowed := range cfg.QuotaReserveAllowedBypassKeys {
			if allowed == entry.Label {
				return true
			}
		}
	}
	return false
}
