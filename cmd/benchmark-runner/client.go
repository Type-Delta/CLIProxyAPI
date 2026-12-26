package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
)

var errUnauthorized = errors.New("CPA rejected the runner token")

type report = benchmark.Report

type client struct {
	baseURL string
	token   string
	http    *http.Client
}

func newClient(baseURL, token string) *client {
	return &client{baseURL: baseURL, token: token, http: &http.Client{Timeout: 30 * time.Second}}
}

func (c *client) poll(ctx context.Context, request benchmark.PollRequest) (benchmark.PollResponse, error) {
	var response benchmark.PollResponse
	err := c.post(ctx, "/v8/benchmark-runner/poll", request, &response)
	return response, err
}

func (c *client) report(ctx context.Context, result report) error {
	return c.post(ctx, "/v8/benchmark-runner/report", result, nil)
}

func (c *client) post(ctx context.Context, path string, body, target any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("User-Agent", "cpa-benchmark-runner/"+runnerVersion)
	response, err := c.http.Do(request)
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }()
	payload, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return err
	}
	switch {
	case response.StatusCode == http.StatusUnauthorized:
		return errUnauthorized
	case response.StatusCode >= http.StatusMultipleChoices:
		return fmt.Errorf("CPA returned HTTP %d: %.200s", response.StatusCode, payload)
	case target == nil:
		return nil
	}
	return json.Unmarshal(payload, target)
}
