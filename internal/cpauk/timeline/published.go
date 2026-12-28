package timeline

import (
	"context"
	"time"
)

var (
	deepSWEChangelog = Link{Label: "DeepSWE changelog", URL: "https://deepswe.datacurve.ai/changelog"}
	deepSWEPaper     = Link{Label: "arXiv:2612.39507", URL: "https://arxiv.org/abs/2612.39507"}
)

type publishedSource struct{}

func NewPublishedSource() Source {
	return publishedSource{}
}

func (publishedSource) Coverage(ctx context.Context) Coverage {
	coverage := Coverage{Source: "published", Available: ctx.Err() == nil}
	if coverage.Available {
		since := time.Date(2026, time.May, 22, 0, 0, 0, 0, time.UTC)
		coverage.Since = &since
	}
	return coverage
}

func (publishedSource) Events(ctx context.Context) ([]Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return []Event{
		publishedEvent(KindPriceChanged, time.May, 22, "deepseek-v4-pro", "DeepSeek V4 Pro price cut",
			Subject{Providers: []string{"deepseek"}, Models: []string{"deepseek-v4-pro"}}, deepSWEChangelog),
		publishedEvent(KindBenchmarkRelease, time.June, 15, "deepswe-1.1", "DeepSWE v1.1 released", Subject{}, deepSWEChangelog),
		publishedEvent(KindBenchmarkResult, time.June, 15, "initial", "DeepSWE v1.1 leaderboard opened",
			Subject{Providers: []string{"anthropic", "google", "moonshotai", "openai"}, Models: []string{
				"claude-fable-5", "claude-opus-4-8", "claude-sonnet-4-6", "gemini-3.1-pro", "gemini-3.5-flash", "gpt-5.4", "gpt-5.5", "kimi-k2.7-code",
			}}, deepSWEChangelog),
		publishedResult(time.June, 21, "zai", "GLM 5.2 results added to DeepSWE", "glm-5.2"),
		publishedResult(time.July, 2, "anthropic", "Claude Sonnet 5 results added to DeepSWE", "claude-sonnet-5"),
		publishedResult(time.July, 10, "openai", "GPT-5.6 Sol, Terra, and Luna results added to DeepSWE", "gpt-5.6-sol", "gpt-5.6-terra", "gpt-5.6-luna"),
		publishedResult(time.July, 14, "meta", "Muse Spark 1.1 results added to DeepSWE", "muse-spark-1.1"),
		publishedResult(time.July, 16, "xai", "Grok 4.5 results added to DeepSWE", "grok-4.5"),
		publishedResult(time.July, 18, "moonshotai", "Kimi K3 results added to DeepSWE", "kimi-k3"),
		publishedResult(time.July, 22, "google", "Gemini 3.6 Flash results added to DeepSWE", "gemini-3.6-flash"),
		publishedResult(time.July, 25, "anthropic", "Claude Opus 5 results added to DeepSWE", "claude-opus-5"),
		publishedEvent(KindPriceChanged, time.July, 30, "gpt-5.6", "GPT-5.6 Terra and Luna price cuts",
			Subject{Providers: []string{"openai"}, Models: []string{"gpt-5.6-terra", "gpt-5.6-luna"}}, deepSWEChangelog),
		publishedResult(time.August, 4, "alibaba", "Qwen 3.8 Max results added to DeepSWE", "qwen3.8-max"),
		publishedResult(time.August, 6, "deepseek", "DeepSeek V4 Flash results added to DeepSWE", "deepseek-v4-flash"),
		publishedResult(time.August, 7, "meta", "Muse Spark 1.2 results added to DeepSWE", "muse-spark-1.2"),
		publishedResult(time.August, 12, "deepseek", "DeepSeek V4 Pro results added to DeepSWE", "deepseek-v4-pro"),
		publishedResult(time.August, 12, "xai", "Grok 4.6 results added to DeepSWE", "grok-4.6"),
		publishedResult(time.August, 13, "google", "Gemini 3.7 Flash results added to DeepSWE", "gemini-3.7-flash"),
		publishedEvent(KindPriceChanged, time.August, 13, "gemini-3.6-flash", "Gemini 3.6 Flash price cut",
			Subject{Providers: []string{"google"}, Models: []string{"gemini-3.6-flash"}}, deepSWEChangelog),
		publishedEvent(KindPriceChanged, time.August, 16, "deepseek-v4", "DeepSeek V4 Pro and Flash prices increased",
			Subject{Providers: []string{"deepseek"}, Models: []string{"deepseek-v4-pro", "deepseek-v4-flash"}}, deepSWEChangelog),
		publishedEvent(KindPriceChanged, time.August, 20, "gpt-5.6-sol", "GPT-5.6 Sol promotional price cut",
			Subject{Providers: []string{"openai"}, Models: []string{"gpt-5.6-sol"}}, deepSWEChangelog),
		publishedResult(time.September, 1, "google", "Gemini 3.8 Flash results added to DeepSWE", "gemini-3.8-flash"),
		publishedResult(time.September, 3, "openai", "GPT-6 Astra results added to DeepSWE", "gpt-6-astra"),
		publishedEvent(KindBenchmarkResult, time.December, 23, "goodhart-mirage", "The Goodhart mirage reports DeepSWE v1.1 results",
			Subject{Providers: []string{"deepseek"}, Models: []string{"deepseek-v4.1-flash"}}, deepSWEPaper),
	}, nil
}

func publishedResult(month time.Month, day int, vendor, title string, models ...string) Event {
	return publishedEvent(KindBenchmarkResult, month, day, models[0], title,
		Subject{Providers: []string{vendor}, Models: models}, deepSWEChangelog)
}

func publishedEvent(kind Kind, month time.Month, day int, key, title string, subject Subject, link Link) Event {
	at := time.Date(2026, month, day, 0, 0, 0, 0, time.UTC)
	info, _ := kindInfo(kind)
	subject.Models = orderedStrings(subject.Models)
	return Event{ID: "published:" + string(kind) + ":" + at.Format(time.DateOnly) + ":" + key,
		Class: info.Class, Kind: kind, Start: at, Precision: PrecisionDay, Severity: SeverityInfo, Origin: OriginPublished,
		Title: title, Subject: subject, Links: []Link{link}}
}
