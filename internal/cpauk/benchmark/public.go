package benchmark

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/MoeForge/moego/json"
)

const (
	// PublicFeedURL publishes daily scores for the same suite. Its terms allow
	// free non-commercial use with attribution, an identifying User-Agent and at
	// most one request an hour.
	PublicFeedURL         = "https://marginlab.ai/status.json"
	publicFeedUserAgent   = "CLIProxyAPI-Benchmarks/1.0"
	publicFeedInterval    = 6 * time.Hour
	publicFeedRetry       = time.Hour
	publicFeedMaxBytes    = 1 << 20
	publicScoresRetention = 2 * 365 * 24 * time.Hour
)

type PublicRate struct {
	PassRate float64 `json:"pass_rate"`
	Passed   int     `json:"passed"`
	Graded   int     `json:"graded"`
}

// PublicScore is one published day for one model. Values are stored unaltered.
type PublicScore struct {
	Tracker           string      `json:"tracker"`
	Label             string      `json:"label"`
	Date              string      `json:"date"`
	Daily             *PublicRate `json:"daily"`
	Weekly            *PublicRate `json:"weekly"`
	Monthly           *PublicRate `json:"monthly"`
	BaselineRate      *float64    `json:"baseline_rate"`
	StatusLabel       string      `json:"status_label,omitempty"`
	CLIVersions       []string    `json:"cli_versions,omitempty"`
	AvgRuntimeSeconds float64     `json:"avg_runtime_seconds,omitempty"`
	URL               string      `json:"url,omitempty"`
}

func fetchPublicScores(ctx context.Context, client *http.Client, url string) ([]PublicScore, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set("User-Agent", publicFeedUserAgent)
	request.Header.Set("Accept", "application/json")
	response, err := client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("fetch public scores: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch public scores: HTTP %d", response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, publicFeedMaxBytes))
	if err != nil {
		return nil, fmt.Errorf("read public scores: %w", err)
	}
	var feed struct {
		Trackers []struct {
			ID                string      `json:"id"`
			Model             string      `json:"model"`
			StatusLabel       string      `json:"status_label"`
			Date              string      `json:"date"`
			BaselinePassRate  *float64    `json:"baseline_pass_rate"`
			Daily             *PublicRate `json:"daily"`
			Weekly            *PublicRate `json:"weekly"`
			Monthly           *PublicRate `json:"monthly"`
			CLIVersions       []string    `json:"cli_versions"`
			AvgRuntimeSeconds float64     `json:"avg_runtime_seconds"`
			URL               string      `json:"url"`
		} `json:"trackers"`
	}
	if err = json.Unmarshal(data, &feed); err != nil {
		return nil, fmt.Errorf("decode public scores: %w", err)
	}
	scores := make([]PublicScore, 0, len(feed.Trackers))
	for _, tracker := range feed.Trackers {
		if _, errDate := time.Parse(time.DateOnly, tracker.Date); errDate != nil || tracker.Model == "" {
			continue
		}
		if !strings.HasPrefix(tracker.URL, "https://") {
			tracker.URL = ""
		}
		scores = append(scores, PublicScore{Tracker: tracker.ID, Label: tracker.Model, Date: tracker.Date,
			Daily: tracker.Daily, Weekly: tracker.Weekly, Monthly: tracker.Monthly,
			BaselineRate: tracker.BaselinePassRate, StatusLabel: tracker.StatusLabel,
			CLIVersions: tracker.CLIVersions, AvgRuntimeSeconds: tracker.AvgRuntimeSeconds, URL: tracker.URL})
	}
	return scores, nil
}

// mergePublicScores replaces same-day entries and drops very old ones.
func mergePublicScores(current, next []PublicScore, now time.Time) []PublicScore {
	cutoff := now.Add(-publicScoresRetention).Format(time.DateOnly)
	merged := make([]PublicScore, 0, len(current)+len(next))
	for _, score := range current {
		replaced := slices.ContainsFunc(next, func(other PublicScore) bool {
			return other.Tracker == score.Tracker && other.Label == score.Label && other.Date == score.Date
		})
		if !replaced && score.Date >= cutoff {
			merged = append(merged, score)
		}
	}
	merged = append(merged, next...)
	slices.SortStableFunc(merged, func(a, b PublicScore) int { return strings.Compare(a.Date, b.Date) })
	return merged
}

// publicLabelMatches reports whether a published label such as "Opus 5.6 (high)"
// names the target's model and effort.
func publicLabelMatches(label string, target Target) bool {
	name, effort, found := strings.Cut(label, "(")
	if !found || !strings.EqualFold(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(effort), ")")), target.Effort) {
		return false
	}
	labelWords, modelWords := nameWords(name), nameWords(target.Model)
	if len(labelWords) == 0 {
		return false
	}
	// Vendor prefixes such as "claude" may be missing from the label, but every
	// version number must be present on both sides.
	for _, word := range labelWords {
		if !slices.Contains(modelWords, word) {
			return false
		}
	}
	for _, word := range modelWords {
		if !slices.Contains(labelWords, word) && word != "claude" && word != target.Effort {
			return false
		}
	}
	return true
}

func nameWords(name string) []string {
	return strings.FieldsFunc(strings.ToLower(name), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}
