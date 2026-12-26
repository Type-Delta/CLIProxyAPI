package config

import "strings"

// managedAPIKeyPrefix marks client key entries whose secret CPA issues and
// rotates itself. The entry's key is a public fixed name: it gives the entry a
// stable key ID in every feature that reads the key list, and never authenticates.
const managedAPIKeyPrefix = "cpa-managed:"

// BenchmarkAPIKey is the fixed name of the client key used by benchmarks.
const BenchmarkAPIKey = managedAPIKeyPrefix + "benchmark"

// IsManagedAPIKey reports whether key names a CPA-managed entry.
func IsManagedAPIKey(key string) bool {
	return strings.HasPrefix(strings.TrimSpace(key), managedAPIKeyPrefix)
}

// WithBenchmarkAPIKey returns entries with the benchmark key appended, or false
// when it is already present.
func WithBenchmarkAPIKey(entries []APIKeyEntry) ([]APIKeyEntry, bool) {
	label := "benchmark"
	for _, entry := range entries {
		if strings.TrimSpace(entry.Key) == BenchmarkAPIKey {
			return entries, false
		}
		if entry.Label == label {
			label = "cpa-benchmark"
		}
	}
	return append(append([]APIKeyEntry(nil), entries...), APIKeyEntry{Key: BenchmarkAPIKey, Label: label}), true
}
