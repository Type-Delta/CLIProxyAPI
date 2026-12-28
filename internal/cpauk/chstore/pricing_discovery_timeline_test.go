package chstore

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestModelsDevFetchIncludesFirstPartyReleaseData(t *testing.T) {
	for _, body := range []string{
		`{"input":5,"output":25}`,
		`{"text":{"input":{"price":5,"unit":"token"},"output":{"price":25,"unit":"token"}}}`,
	} {
		calls := 0
		client := &http.Client{Transport: modelsDevTransport(func(request *http.Request) (*http.Response, error) {
			calls++
			if request.URL.String() != modelsDevV2URL {
				t.Fatalf("unexpected URL %s", request.URL)
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{
				"openai":{"models":{"gpt-test":{"release_date":"2026-05-01","status":"deprecated","cost":` + body + `}}},
				"openrouter":{"models":{"gpt-test":{"release_date":"2026-05-02","cost":{"input":50,"output":250}}}},
				"moonshotai":{"models":{"kimi-test":{"release_date":"2026-05"}}},
				"llama":{"models":{"llama-test":{"id":"llama-test","release_date":"2026-01-01"}}}
			}`))}, nil
		})}
		catalog, err := newModelsDevFetcher(client).Fetch(context.Background())
		if err != nil || calls != 1 || len(catalog.ModelReleases) != 3 {
			t.Fatalf("calls=%d, releases=%+v, error=%v", calls, catalog.ModelReleases, err)
		}
		llama, kimi, gpt := catalog.ModelReleases[0], catalog.ModelReleases[1], catalog.ModelReleases[2]
		if llama.Vendor != "meta" || kimi.Vendor != "moonshotai" || kimi.HasTokenPrices ||
			gpt.Vendor != "openai" || gpt.Model != "gpt-test" || gpt.ReleaseDate != "2026-05-01" || gpt.Status != "deprecated" ||
			!gpt.HasTokenPrices || gpt.InputPerMillion != 5e9 || gpt.OutputPerMillion != 25e9 {
			t.Fatalf("wrong release data: %+v", catalog.ModelReleases)
		}
	}
}

func TestModelsDevReleasesSkipResoldModels(t *testing.T) {
	releases := modelsDevReleases(map[string]modelsDevProvider{
		"alibaba":    {Models: map[string]modelsDevModel{"kimi-k3": {ReleaseDate: "2026-07-16"}, "qwen3": {ReleaseDate: "2026-01-02"}}},
		"moonshotai": {Models: map[string]modelsDevModel{"kimi-k3": {ReleaseDate: "2026-07-16"}}},
	})
	if len(releases) != 2 || releases[0].Vendor != "alibaba" || releases[0].Model != "qwen3" || releases[1].Vendor != "moonshotai" {
		t.Fatalf("releases = %+v", releases)
	}
}
