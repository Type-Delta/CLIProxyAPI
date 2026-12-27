package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
	log "github.com/sirupsen/logrus"
)

const (
	keyPlaceholder = "cpa-benchmark-key"
	// keptRuns is how many finished task logs stay on disk for debugging.
	keptRuns  = 50
	stopGrace = 30 * time.Second
	// gradingLimit ends hidden tests that hang. They normally take under five minutes.
	gradingLimit = 20 * time.Minute
)

// keyVariables are the variables the official CLIs read their API key from.
var keyVariables = []string{"ANTHROPIC_API_KEY", "OPENAI_API_KEY", "GEMINI_API_KEY"}

type task struct {
	assignment benchmark.Assignment
	cliVersion string
	key        string
	cpaURL     string
}

// execute runs one task in its own container and reads the graded result.
func (t *tools) execute(ctx context.Context, item task) report {
	result := report{Lease: item.assignment.Lease, Outcome: benchmark.OutcomeInvalid, Reason: benchmark.ReasonRunnerError}
	id := taskID(item.assignment.Lease)
	directory := filepath.Join(t.workDir, "runs", id)
	secrets, err := os.MkdirTemp(t.secretsDir(), "task-*")
	if err != nil {
		result.Detail = cleanDetail(err.Error(), t.workDir, item.key)
		log.WithError(err).Error("failed to create a private directory")
		return result
	}
	defer func() {
		_ = os.RemoveAll(secrets)
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		t.removeContainers(cleanup, id)
		t.pruneRuns()
	}()
	if item.assignment.Harness == benchmark.HarnessCodex {
		err = checkCodexCatalog(ctx, item)
	}
	var sealed sealedCase
	if err == nil {
		sealed, err = t.seal(ctx, item.assignment.Case)
	}
	// The tool enforces the limit itself; this stops it if it does not.
	limited, cancel := context.WithTimeout(ctx, time.Duration(item.assignment.TimeoutSeconds)*time.Second+time.Minute)
	defer cancel()
	if err == nil {
		if item.assignment.Harness == benchmark.HarnessAntigravity {
			result.SessionID = "agy:" + id
		}
		go limitGrading(limited, cancel, filepath.Join(directory, "output"), 15*time.Second, gradingLimit)
		err = t.run(limited, item, sealed, id, directory, secrets)
	}
	stopped := limited.Err() != nil
	if errors.Is(limited.Err(), context.DeadlineExceeded) && !gradingStarted(filepath.Join(directory, "output")) {
		result.Reason = benchmark.ReasonTimeout
		if result.Detail == "" {
			result.Detail = "task exceeded its time limit"
		}
	}
	if err != nil {
		if result.Detail == "" {
			result.Detail = cleanDetail(err.Error(), t.workDir, item.key)
		}
		log.WithError(err).WithField("lease", item.assignment.Lease).Warn("benchmark tool returned an error")
	}
	if ctx.Err() == nil {
		readResult(filepath.Join(directory, "output"), item.assignment.Harness, stopped, &result, t.workDir, item.key)
		result.Scan = scanTranscript(filepath.Join(directory, "output"), item.assignment.Case, sealed.fix, t.workDir, item.key)
	}
	return result
}

func (t *tools) run(ctx context.Context, item task, sealed sealedCase, id, directory, secrets string) error {
	assignment := item.assignment
	if assignment.Case != filepath.Base(assignment.Case) || strings.HasPrefix(assignment.Case, ".") {
		return fmt.Errorf("invalid task name %q", assignment.Case)
	}
	if err := os.RemoveAll(directory); err != nil {
		return err
	}
	suite := filepath.Join(directory, "suite")
	if err := os.CopyFS(filepath.Join(suite, "cases", assignment.Case), os.DirFS(filepath.Join(t.suite, "cases", assignment.Case))); err != nil {
		return fmt.Errorf("copy task: %w", err)
	}
	promptPath := filepath.Join(suite, "cases", assignment.Case, "prompt.md")
	prompt, err := os.ReadFile(promptPath)
	if err != nil {
		return fmt.Errorf("read the prompt: %w", err)
	}
	if err = os.WriteFile(promptPath, taskIDPattern.ReplaceAll(prompt, nil), 0o600); err != nil {
		return err
	}
	hosts, names, addresses, err := allowedHosts(ctx, assignment.Harness, item.cpaURL)
	if err != nil {
		return err
	}
	if err := sealed.useHiddenTests(filepath.Join(suite, "cases", assignment.Case, "tests")); err != nil {
		return fmt.Errorf("prepare the hidden tests: %w", err)
	}
	preamble, err := os.ReadFile(filepath.Join(t.suite, "preamble-prompt.md"))
	if err != nil {
		return fmt.Errorf("read preamble: %w", err)
	}
	agent := filepath.Join(directory, "agent")
	if err = os.MkdirAll(agent, 0o700); err != nil {
		return err
	}
	definition, err := filepath.Rel(agent, filepath.Join(t.evals, "configs", "agent-definitions", string(assignment.Harness)))
	if err != nil {
		return err
	}
	config, err := agentConfig(item, filepath.ToSlash(definition))
	if err != nil {
		return err
	}
	keyFile := filepath.Join(secrets, "key")
	files := map[string]string{
		filepath.Join(suite, "preamble-prompt.md"): string(preamble),
		filepath.Join(suite, "suite.toml"):         fmt.Sprintf("kind = \"test_suite\"\nname = %q\ncases = [%q]\n", suiteName, assignment.Case),
		filepath.Join(agent, "config.toml"):        config,
		// CPA repeats failed tasks itself, once their quota is back.
		filepath.Join(directory, "eval.toml"): fmt.Sprintf("kind = \"eval_config\"\nname = \"cpa\"\nmax_concurrency = 1\nfail_fast = false\nsamples_per_case = 1\nretry_count = 0\ninstance_timeout_seconds = %d\n",
			assignment.TimeoutSeconds),
		keyFile: taskKey(item, id),
	}
	for path, content := range files {
		if err = os.WriteFile(path, []byte(content), 0o600); err != nil {
			return err
		}
	}
	arguments := []string{"run", "--suite", suite, "--agent-config", agent, "--eval", filepath.Join(directory, "eval.toml"),
		"--output", filepath.Join(directory, "output"), "--docker-binary", t.docker, "--non-interactive"}
	if assignment.Harness == benchmark.HarnessAntigravity {
		arguments = append(arguments, "--agent-env", "GOOGLE_GEMINI_BASE_URL="+item.cpaURL)
	}
	command := exec.CommandContext(ctx, t.margin, arguments...)
	command.Cancel = func() error { return command.Process.Signal(syscall.SIGTERM) }
	command.WaitDelay = stopGrace
	logFile, err := os.OpenFile(filepath.Join(directory, "margin.log"), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = logFile.Close() }()
	command.Stdout, command.Stderr = logFile, logFile
	command.Dir = directory
	command.Env = []string{"HOME=" + filepath.Join(t.workDir, "home"), "PATH=" + os.Getenv("PATH"),
		"CPA_TASK_ID=" + id, "CPA_TASK_KEY_FILE=" + keyFile,
		"CPA_TASK_SOURCE_IMAGE=" + sealed.source, "CPA_TASK_IMAGE=" + sealed.image, "CPA_TASK_HOSTS=" + hosts, "CPA_TASK_NAMES=" + names, "CPA_TASK_ADDRESSES=" + addresses}
	for _, name := range []string{"DOCKER_HOST", "DOCKER_DEFAULT_PLATFORM"} {
		if value := os.Getenv(name); value != "" {
			command.Env = append(command.Env, name+"="+value)
		}
	}
	for _, name := range keyVariables {
		command.Env = append(command.Env, name+"="+keyPlaceholder)
	}
	return command.Run()
}

// checkCodexCatalog makes sure the catalog Codex loads from CPA lists the model.
// Without its row, Codex would fall back to generic instructions and limits
// without saying so, and the score would not reflect the model.
func checkCodexCatalog(ctx context.Context, item task) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	address := item.cpaURL + "/v1/models?client_version=" + url.QueryEscape(item.cliVersion)
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+item.key)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return fmt.Errorf("read CPA's Codex catalog: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("read CPA's Codex catalog: HTTP %d", response.StatusCode)
	}
	var catalog struct {
		Models []struct {
			Slug string `json:"slug"`
		} `json:"models"`
	}
	if err = json.NewDecoder(io.LimitReader(response.Body, 64<<20)).Decode(&catalog); err != nil {
		return fmt.Errorf("decode CPA's Codex catalog: %w", err)
	}
	for _, model := range catalog.Models {
		if model.Slug == item.assignment.Model {
			return nil
		}
	}
	return fmt.Errorf("CPA's Codex catalog does not list %q", item.assignment.Model)
}

// agentConfig points each official CLI at CPA and turns off its web tools, which could
// find a task's published fix. Antigravity can only be stopped from opening pages here;
// CPA refuses its searches. Names and versions are quoted, so values from CPA cannot add settings.
func agentConfig(item task, definition string) (string, error) {
	assignment := item.assignment
	model, effort := assignment.Model, assignment.Effort
	header := fmt.Sprintf("kind = \"agent_config\"\nname = \"cpa\"\ndefinition = %s\nmode = \"direct\"\n\n[input]\n", tomlString(definition))
	version := tomlString(item.cliVersion)
	switch assignment.Harness {
	case benchmark.HarnessCodex:
		config := strings.Join([]string{
			"model = " + tomlString(model),
			"model_reasoning_effort = " + tomlString(effort),
			`approval_policy = "never"`,
			`sandbox_mode = "workspace-write"`,
			`model_provider = "cpa"`,
			`web_search = "disabled"`,
			"",
			"[model_providers.cpa]",
			`name = "CLIProxyAPI"`,
			"base_url = " + tomlString(item.cpaURL+"/v1"),
			`wire_api = "responses"`,
			// The wait doubles from 0.2 seconds, so twelve cover about 14 minutes of trouble.
			`stream_max_retries = 12`,
			`http_headers = { "x-openai-actor-authorization" = "cpa" }`,
			// auth.command, unlike env_key, makes Codex load CPA's model catalog.
			`auth = { command = "sh", args = ["-c", "printf %s \"$OPENAI_API_KEY\""] }`,
			"",
		}, "\n")
		return header + "codex_version = " + version + "\nstartup_args = []\nrun_args = []\nconfig_toml = " + tomlString(config) + "\n", nil
	case benchmark.HarnessClaude:
		settings, err := json.Marshal(map[string]any{"model": model, "effortLevel": effort, "permissionMode": "acceptEdits",
			"permissions": map[string]any{"deny": []string{"WebSearch", "WebFetch"}},
			"env": map[string]string{"ANTHROPIC_BASE_URL": item.cpaURL,
				// Without the watchdog, Opus with an API key stops at the third overload.
				"CLAUDE_CODE_RETRY_WATCHDOG": "1", "CLAUDE_CODE_RETRY_WATCHDOG_MAX_WAIT_MS": "1800000"}})
		if err != nil {
			return "", err
		}
		return header + "claude_version = " + version + fmt.Sprintf("\nstartup_args = [\"--model\", %s, \"--effort\", %s]\nrun_args = []\nsettings_json = %s\n",
			tomlString(model), tomlString(effort), tomlString(string(settings))), nil
	case benchmark.HarnessAntigravity:
		// Antigravity names the effort inside the model ID.
		for _, level := range benchmark.Efforts {
			model = strings.TrimSuffix(model, "-"+level)
		}
		model += "-" + effort
		return header + "agy_version = " + version + "\nstartup_args = []\nrun_args = []\nmodel = " + tomlString(model) + "\nsettings_json = " + tomlString(`{"permissions":{"deny":["read_url(*)"]}}`) + "\n", nil
	default:
		return "", fmt.Errorf("unsupported harness %q", assignment.Harness)
	}
}

// tomlString quotes a basic TOML string. JSON escapes are a subset of TOML's.
func tomlString(value string) string {
	data, _ := json.Marshal(value)
	return string(data)
}

// gradingStarted reports whether the model finished and the hidden tests began. A time limit
// that passes after that is the runner's failure, which CPA retries, not a slow model.
func gradingStarted(output string) bool {
	paths, err := filepath.Glob(filepath.Join(output, "instances", "*", "test", "test_stdout.txt"))
	return err == nil && len(paths) > 0
}

// limitGrading stops the task when its hidden tests run longer than limit.
func limitGrading(ctx context.Context, stop context.CancelFunc, output string, interval, limit time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for !gradingStarted(output) {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
	select {
	case <-ctx.Done():
	case <-time.After(limit):
		log.WithField("task", filepath.Base(filepath.Dir(output))).Warn("the hidden tests did not finish in time")
		stop()
	}
}

func taskID(lease string) string {
	return strings.ReplaceAll(lease, ":", "-")
}

// readResult fills result from the tool's files. A stopped task keeps its invalid outcome,
// because interrupted hidden tests can look like failed ones.
func readResult(output string, harness benchmark.Harness, stopped bool, result *report, redactions ...string) {
	paths, err := filepath.Glob(filepath.Join(output, "instances", "*", "result.json"))
	if err != nil {
		setResultDetail(result, cleanDetail("inspect results: "+err.Error(), redactions...))
		return
	}
	if len(paths) == 0 {
		setResultDetail(result, "result.json was not found")
		return
	}
	if len(paths) != 1 {
		setResultDetail(result, fmt.Sprintf("found %d result.json files", len(paths)))
		return
	}
	var graded struct {
		FinalState         string    `json:"final_state"`
		InfraFailureReason string    `json:"infra_failure_reason"`
		InstalledVersion   string    `json:"installed_version"`
		AgentStartedAt     time.Time `json:"agent_started_at"`
		AgentEndedAt       time.Time `json:"agent_ended_at"`
	}
	data, errRead := os.ReadFile(paths[0])
	if errRead != nil {
		setResultDetail(result, cleanDetail("read result.json: "+errRead.Error(), redactions...))
		return
	}
	if err = json.Unmarshal(data, &graded); err != nil {
		setResultDetail(result, "result.json was invalid")
		return
	}
	result.Detail = ""
	result.CLIVersion = cleanVersion(graded.InstalledVersion)
	if duration := graded.AgentEndedAt.Sub(graded.AgentStartedAt); !graded.AgentStartedAt.IsZero() && duration > 0 {
		result.AgentMS = duration.Milliseconds()
	}
	var trajectory struct {
		SessionID string `json:"session_id"`
	}
	if data, errRead := os.ReadFile(filepath.Join(filepath.Dir(paths[0]), "trajectory.json")); errRead == nil &&
		json.Unmarshal(data, &trajectory) == nil && trajectory.SessionID != "" && sessionPrefix[harness] != "" {
		result.SessionID = sessionPrefix[harness] + trajectory.SessionID
	}
	if stopped {
		setResultDetail(result, "the task was stopped at its time limit")
		return
	}
	switch graded.FinalState {
	case "succeeded":
		result.Outcome, result.Reason = benchmark.OutcomePass, ""
	case "test_failed":
		result.Outcome, result.Reason = benchmark.OutcomeFail, ""
	default:
		if graded.InfraFailureReason == "instance_timeout" && !gradingStarted(output) {
			result.Reason = benchmark.ReasonTimeout
		}
		if graded.FinalState == "" {
			graded.FinalState = "unknown"
		}
		detail := "final state " + graded.FinalState
		if graded.InfraFailureReason != "" {
			detail += ": " + graded.InfraFailureReason
		}
		setResultDetail(result, cleanDetail(detail, redactions...))
	}
}

func setResultDetail(result *report, detail string) {
	if result.Detail == "" {
		result.Detail = detail
	}
}

// taskKey adds the task to the key for Antigravity, which sends no session ID in API-key
// mode. CPA reads the task as the session, so tasks running together stay apart.
func taskKey(item task, id string) string {
	if item.assignment.Harness == benchmark.HarnessAntigravity {
		return item.key + "." + id
	}
	return item.key
}

// sessionPrefix matches how CPA names the sessions of the CLIs that send one.
var sessionPrefix = map[benchmark.Harness]string{
	benchmark.HarnessClaude: "claude:",
	benchmark.HarnessCodex:  "codex:",
}

// cleanVersion turns "codex-cli 0.180.0" or "2.1.358 (Claude Code)" into the number.
func cleanVersion(raw string) string {
	for _, word := range strings.Fields(raw) {
		if first, _, found := strings.Cut(word, "."); found {
			if _, err := strconv.Atoi(first); err == nil {
				return word
			}
		}
	}
	return strings.TrimSpace(raw)
}

// pruneRuns keeps the most recently started task directories.
func (t *tools) pruneRuns() {
	root := filepath.Join(t.workDir, "runs")
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) <= keptRuns {
		return
	}
	started := make(map[string]time.Time, len(entries))
	for _, entry := range entries {
		if info, errInfo := entry.Info(); errInfo == nil {
			started[entry.Name()] = info.ModTime()
		}
	}
	slices.SortFunc(entries, func(a, b os.DirEntry) int { return started[a.Name()].Compare(started[b.Name()]) })
	for _, entry := range entries[:len(entries)-keptRuns] {
		_ = os.RemoveAll(filepath.Join(root, entry.Name()))
	}
}
