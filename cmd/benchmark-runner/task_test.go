package main

import (
	"context"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
)

func TestDockerWrapperKeepsKeyOutOfArguments(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the runner needs a POSIX shell")
	}
	directory := t.TempDir()
	write := func(name, content string, mode os.FileMode) string {
		path := filepath.Join(directory, name)
		if err := os.WriteFile(path, []byte(content), mode); err != nil {
			t.Fatal(err)
		}
		return path
	}
	write("docker", "#!/bin/sh\nprintf '%s\\n' \"$@\"\necho \"env=$OPENAI_API_KEY\"\n", 0o700)
	wrapper := write("wrapper", dockerWrapper("/work dir", "6g"), 0o700)
	command := exec.Command(wrapper, "run", "-d", "-e", "OPENAI_API_KEY="+keyPlaceholder, "-e", "OTHER=a b", "image", "-lc", "sleep; done")
	command.Env = []string{"PATH=" + directory + ":" + os.Getenv("PATH"), "CPA_TASK_ID=t1", "CPA_TASK_KEY_FILE=" + write("key", "sk-secret", 0o600)}
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, output)
	}
	lines := strings.Split(strings.TrimSpace(string(output)), "\n")
	want := []string{"run", "--label", containerLabel + "=/work dir", "--label", containerLabel + "-task=t1", "--memory", "6g",
		"-d", "-e", "OPENAI_API_KEY", "-e", "OTHER=a b", "image", "-lc", "sleep; done", "env=sk-secret"}
	if !slices.Equal(lines, want) {
		t.Fatalf("arguments = %q", lines)
	}
}

func TestAgentConfigQuotesValues(t *testing.T) {
	for _, harness := range []benchmark.Harness{benchmark.HarnessCodex, benchmark.HarnessClaude, benchmark.HarnessAntigravity} {
		config, err := agentConfig(task{assignment: benchmark.Assignment{Harness: harness, Model: "m\"\nevil = \"1", Effort: "high"},
			cliVersion: "1.2.3", cpaURL: "https://cpa.example", key: "sk-secret"}, "../definition")
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(config, "\nevil") || strings.Contains(config, "sk-secret") {
			t.Errorf("%s config is unsafe:\n%s", harness, config)
		}
	}
	if _, err := agentConfig(task{assignment: benchmark.Assignment{Harness: "other"}}, ""); err == nil {
		t.Error("an unknown harness was accepted")
	}
}

func TestAntigravityModelCarriesTheEffort(t *testing.T) {
	for _, model := range []string{"gemini-4-neon", "gemini-4-neon-high", "gemini-4-neon-xhigh"} {
		config, err := agentConfig(task{assignment: benchmark.Assignment{Harness: benchmark.HarnessAntigravity, Model: model, Effort: "medium"}}, "d")
		if err != nil || !strings.Contains(config, `model = "gemini-4-neon-medium"`) {
			t.Errorf("%s: %v\n%s", model, err, config)
		}
	}
}

func TestReadResult(t *testing.T) {
	tests := []struct {
		name, result, trajectory string
		want                     report
	}{
		{"pass", `{"final_state":"succeeded","installed_version":"codex-cli 0.180.0","agent_started_at":"2026-12-26T10:00:00Z","agent_ended_at":"2026-12-26T10:01:00Z"}`,
			`{"session_id":"abc"}`, report{Outcome: benchmark.OutcomePass, CLIVersion: "0.180.0", SessionID: "codex:abc", AgentMS: 60000}},
		{"fail", `{"final_state":"test_failed","installed_version":"2.1.358 (Claude Code)"}`, ``, report{Outcome: benchmark.OutcomeFail, CLIVersion: "2.1.358"}},
		{"timeout", `{"final_state":"infra_failed","infra_failure_reason":"instance_timeout"}`, ``, report{Outcome: benchmark.OutcomeInvalid, Reason: benchmark.ReasonTimeout}},
		{"agent failure", `{"final_state":"infra_failed","infra_failure_reason":"agent_failed"}`, ``, report{Outcome: benchmark.OutcomeInvalid, Reason: benchmark.ReasonRunnerError}},
		{"broken file", `{`, ``, report{Outcome: benchmark.OutcomeInvalid, Reason: benchmark.ReasonRunnerError}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			instance := filepath.Join(t.TempDir(), "instances", "one")
			if err := os.MkdirAll(instance, 0o700); err != nil {
				t.Fatal(err)
			}
			_ = os.WriteFile(filepath.Join(instance, "result.json"), []byte(test.result), 0o600)
			if test.trajectory != "" {
				_ = os.WriteFile(filepath.Join(instance, "trajectory.json"), []byte(test.trajectory), 0o600)
			}
			got := report{Outcome: benchmark.OutcomeInvalid, Reason: benchmark.ReasonRunnerError}
			readResult(filepath.Dir(filepath.Dir(instance)), benchmark.HarnessCodex, &got)
			if got != test.want {
				t.Fatalf("got %+v, want %+v", got, test.want)
			}
		})
	}
}

func TestReadCaseTitles(t *testing.T) {
	suite := t.TempDir()
	prompts := map[string]string{
		"plain":   "# Task\n\n# feat(os): support Amazon Linux 2023\n\n## What?\n",
		"heading": "# Task\n\n# Title:\n\nCollection names accept keywords\n\n## Description\n",
		"label":   "# Task\n\n\"## Title: Responses lack a reason\n",
		"bug":     "# Task\n\n**Title: [Bug]: `BatchEvaluate` fails ##Description: more\n",
	}
	cases := []string{"missing"}
	for name, prompt := range prompts {
		cases = append(cases, name)
		_ = os.MkdirAll(filepath.Join(suite, "cases", name), 0o700)
		_ = os.WriteFile(filepath.Join(suite, "cases", name, "prompt.md"), []byte(prompt), 0o600)
	}
	want := map[string]string{"plain": "feat(os): support Amazon Linux 2023", "heading": "Collection names accept keywords",
		"label": "Responses lack a reason", "bug": "BatchEvaluate fails"}
	if titles := readCaseTitles(suite, cases); !maps.Equal(titles, want) {
		t.Fatalf("titles = %v", titles)
	}
}

func TestReadSuiteCasesKeepsOrder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "suite.toml")
	_ = os.WriteFile(path, []byte("name = \"suite\"\ncases = [\n  \"b__1\",\n  \"a.2-x\",\n]\n"), 0o600)
	cases, err := readSuiteCases(path)
	if err != nil || !slices.Equal(cases, []string{"b__1", "a.2-x"}) {
		t.Fatalf("cases = %v, err = %v", cases, err)
	}
}

func TestCodexFollowsCPACatalog(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" || r.URL.Query().Get("client_version") != "0.180.0" || r.Header.Get("Authorization") != "Bearer sk-secret" {
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, `{"models":[{"slug":"gpt-6.2-sol","supports_search_tool":true},{"slug":"glm-5.4","supports_search_tool":false},{"slug":"unknown"}]}`)
	}))
	defer server.Close()
	for model, disabled := range map[string]bool{"gpt-6.2-sol": false, "glm-5.4": true, "unknown": false} {
		item := task{cliVersion: "0.180.0", key: "sk-secret", cpaURL: server.URL,
			assignment: benchmark.Assignment{Harness: benchmark.HarnessForModel(model), Model: model, Effort: "high"}}
		var err error
		if item.noWebSearch, err = codexLacksWebSearch(context.Background(), item); err != nil {
			t.Fatal(err)
		}
		config, err := agentConfig(item, "d")
		if err != nil || strings.Contains(config, `web_search = \"disabled\"`) != disabled {
			t.Errorf("%s: %v\n%s", model, err, config)
		}
	}
	if _, err := codexLacksWebSearch(context.Background(), task{cliVersion: "0.180.0", key: "sk-secret", cpaURL: server.URL,
		assignment: benchmark.Assignment{Model: "gone"}}); err == nil {
		t.Error("a model without catalog metadata was accepted")
	}
}

func TestTaskThatIgnoresItsLimitIsATimeout(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the runner needs a POSIX shell")
	}
	work := t.TempDir()
	runTools := &tools{workDir: work, margin: filepath.Join(work, "margin"), docker: "true", evals: work, suite: filepath.Join(work, "suite")}
	for _, directory := range []string{runTools.secretsDir(), filepath.Join(runTools.suite, "cases", "one")} {
		if err := os.MkdirAll(directory, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for path, content := range map[string]string{runTools.margin: "#!/bin/sh\nexec sleep 60\n", filepath.Join(runTools.suite, "preamble-prompt.md"): ""} {
		if err := os.WriteFile(path, []byte(content), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	// The kill comes five minutes after the task's own limit.
	assignment := benchmark.Assignment{Lease: "s:0:1", Case: "one", Harness: benchmark.HarnessClaude, Model: "m", Effort: "high", TimeoutSeconds: -299}
	if result := runTools.execute(context.Background(), task{assignment: assignment, key: "k"}); result.Outcome != benchmark.OutcomeInvalid || result.Reason != benchmark.ReasonTimeout {
		t.Fatalf("result = %+v", result)
	}
	if left, err := os.ReadDir(runTools.secretsDir()); err != nil || len(left) != 0 {
		t.Fatalf("key files left: %v %v", left, err)
	}
}

func TestSetKeepsItsCLIVersionsAcrossRestarts(t *testing.T) {
	runTools := &tools{workDir: t.TempDir()}
	runTools.saveVersions("a", map[benchmark.Harness]string{benchmark.HarnessCodex: "1.2.3"})
	if got := runTools.loadVersions("a")[benchmark.HarnessCodex]; got != "1.2.3" {
		t.Errorf("same set uses %q", got)
	}
	if got := runTools.loadVersions("b"); len(got) != 0 {
		t.Errorf("a new set reuses %v", got)
	}
}
