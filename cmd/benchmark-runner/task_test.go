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
	"time"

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
	write("docker", `#!/bin/sh
case "$*" in
  version*) echo arm64; exit ;;
  *"NET_ADMIN --network container:task-1 "*" cpa.example") echo proxy-1; exit ;;
  "exec proxy-1 "*" 192.0.2.1") [ -z "${ROUTES_FAIL:-}" ]; exit ;;
esac
printf '%s\n' "$@" "env=$OPENAI_API_KEY" >&2
[ "$1" != run ] || echo task-1
`, 0o700)
	wrapper := write("wrapper", dockerWrapper("/work dir", "6g"), 0o700)
	command := exec.Command(wrapper, "run", "-d", "-e", "OPENAI_API_KEY="+keyPlaceholder, "-e", "OTHER=a b", "published", "-lc", "sleep; done")
	command.Env = []string{"PATH=" + directory + ":" + os.Getenv("PATH"), "CPA_TASK_ID=t1", "CPA_TASK_KEY_FILE=" + write("key", "sk-secret", 0o600),
		"CPA_TASK_SOURCE_IMAGE=published", "CPA_TASK_IMAGE=sealed", "CPA_TASK_HOSTS=--add-host cpa.example:192.0.2.1", "CPA_TASK_NAMES=cpa.example", "CPA_TASK_ADDRESSES=192.0.2.1"}
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, output)
	}
	lines := strings.Split(strings.TrimSpace(string(output)), "\n")
	want := []string{"run", "--label", containerLabel + "=/work dir", "--label", containerLabel + "-task=t1", "--memory", "6g",
		"--cap-drop", "NET_RAW", "--dns", "127.0.0.1", "--add-host", "cpa.example:192.0.2.1", "-d", "-e", "OPENAI_API_KEY", "-e", "OTHER=a b", "sealed", "-lc", "sleep; done", "env=sk-secret", "task-1"}
	if !slices.Equal(lines, want) {
		t.Fatalf("arguments = %q", lines)
	}
	other := exec.Command(wrapper, "run", "other-image")
	other.Env = command.Env
	if output, err = other.CombinedOutput(); err == nil {
		t.Fatalf("a task started from an image that was not sealed: %s", output)
	}
	open := exec.Command(wrapper, "run", "published")
	open.Env = append(slices.Clone(command.Env), "ROUTES_FAIL=1")
	var messages strings.Builder
	open.Stderr = &messages
	if output, err = open.Output(); err == nil || len(output) != 0 || !strings.HasSuffix(messages.String(), "rm\n-f\ntask-1\nenv=sk-secret\n") {
		t.Fatalf("a task started with an open network: %s%s", output, messages.String())
	}
}

// A model once typed GitHub's IP address from memory and downloaded the fix.
func TestTaskReachesOnlyAllowedAddresses(t *testing.T) {
	if os.Getenv("CPA_BENCHMARK_RESOURCE_INTEGRATION") != "1" {
		t.Skip("set CPA_BENCHMARK_RESOURCE_INTEGRATION=1 to run the Docker integration")
	}
	directory := t.TempDir()
	wrapper, key := filepath.Join(directory, "wrapper"), filepath.Join(directory, "key")
	for path, content := range map[string]string{wrapper: dockerWrapper(directory, "64m"), key: "sk-secret"} {
		if err := os.WriteFile(path, []byte(content), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { (&tools{workDir: directory}).removeContainers(context.Background(), "") })
	docker := func(arguments ...string) string {
		output, err := exec.Command("docker", arguments...).CombinedOutput()
		if err != nil {
			t.Fatalf("docker %v: %v: %s", arguments, err, output)
		}
		return strings.TrimSpace(string(output))
	}
	server := docker("run", "-d", "--rm", "--label", containerLabel+"="+directory, monitorImage, "sh", "-c", "echo from-cpa >index.html; exec httpd -f -p 8080")
	address := docker("inspect", "-f", "{{.NetworkSettings.Networks.bridge.IPAddress}}", server)
	// The benchmark tool starts an idle container with a published port, then asks for the port.
	command := exec.Command(wrapper, "run", "-d", "-p", "127.0.0.1::8080", "published", "httpd", "-f", "-p", "8080")
	command.Env = append(os.Environ(), "CPA_TASK_ID=routes", "CPA_TASK_KEY_FILE="+key, "CPA_TASK_SOURCE_IMAGE=published",
		"CPA_TASK_IMAGE="+monitorImage, "CPA_TASK_HOSTS=--add-host cpa.example:"+address, "CPA_TASK_NAMES=cpa.example", "CPA_TASK_ADDRESSES="+address)
	command.Stderr = os.Stderr
	container, err := command.Output()
	if err != nil {
		t.Fatal(err)
	}
	id := strings.TrimSpace(string(container))
	response, err := http.Get("http://" + docker("port", id, "8080"))
	if err != nil {
		t.Fatalf("the published port does not answer: %v", err)
	}
	_ = response.Body.Close()
	output := docker("exec", id, "sh", "-c", `cat /etc/resolv.conf /etc/hosts; ip route
wget -T 5 -q -O - http://cpa.example:8080/ 2>&1
echo "by address: $(wget -T 5 -q -O - http://`+address+`:8080/ 2>&1)"
echo "by another name: $(wget -T 5 -q -O - --header 'Host: mirror.example' http://cpa.example:8080/ 2>&1)"
echo "elsewhere: $(wget -T 5 -q -O - http://203.0.113.9/ 2>&1)"
ip route add default via 172.17.0.1 2>&1; ping -c 1 -W 2 `+address+` 2>&1; true`)
	for _, want := range []string{"nameserver 127.0.0.1", address + " via ", "\nfrom-cpa\n", "by address: wget", "by another name: wget", "elsewhere: wget", "not permitted", "permission denied"} {
		if !strings.Contains(output, want) {
			t.Errorf("missing %q in:\n%s", want, output)
		}
	}
	if strings.Contains(output, "default via") {
		t.Errorf("the task has a default route:\n%s", output)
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
		{"timeout", `{"final_state":"infra_failed","infra_failure_reason":"instance_timeout"}`, ``, report{Outcome: benchmark.OutcomeInvalid, Reason: benchmark.ReasonTimeout, Detail: "final state infra_failed: instance_timeout"}},
		{"agent failure", `{"final_state":"infra_failed","infra_failure_reason":"agent_failed"}`, ``, report{Outcome: benchmark.OutcomeInvalid, Reason: benchmark.ReasonRunnerError, Detail: "final state infra_failed: agent_failed"}},
		{"broken file", `{`, ``, report{Outcome: benchmark.OutcomeInvalid, Reason: benchmark.ReasonRunnerError, Detail: "result.json was invalid"}},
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
			readResult(filepath.Dir(filepath.Dir(instance)), benchmark.HarnessCodex, false, &got)
			if got != test.want {
				t.Fatalf("got %+v, want %+v", got, test.want)
			}
		})
	}
}

func TestTimeLimitDuringGradingIsNotAModelTimeout(t *testing.T) {
	output := t.TempDir()
	instance := filepath.Join(output, "instances", "one")
	if err := os.MkdirAll(filepath.Join(instance, "test"), 0o700); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(instance, "result.json"), []byte(`{"final_state":"infra_failed","infra_failure_reason":"instance_timeout"}`), 0o600)
	for _, want := range []string{benchmark.ReasonTimeout, benchmark.ReasonRunnerError} {
		got := report{Outcome: benchmark.OutcomeInvalid, Reason: benchmark.ReasonRunnerError}
		readResult(output, benchmark.HarnessCodex, false, &got)
		if got.Reason != want {
			t.Fatalf("got %q, want %q", got.Reason, want)
		}
		_ = os.WriteFile(filepath.Join(instance, "test", "test_stdout.txt"), nil, 0o600)
	}
}

func TestStoppedTaskIsNeverScored(t *testing.T) {
	output := t.TempDir()
	instance := filepath.Join(output, "instances", "one")
	if err := os.MkdirAll(instance, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, state := range []string{"succeeded", "test_failed"} {
		if err := os.WriteFile(filepath.Join(instance, "result.json"), []byte(`{"final_state":"`+state+`","installed_version":"codex-cli 0.180.0"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		got := report{Outcome: benchmark.OutcomeInvalid, Reason: benchmark.ReasonRunnerError}
		readResult(output, benchmark.HarnessCodex, true, &got)
		if got.Outcome != benchmark.OutcomeInvalid || got.Reason != benchmark.ReasonRunnerError || got.CLIVersion != "0.180.0" {
			t.Fatalf("%s: got %+v", state, got)
		}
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

func TestReadSuiteCasesKeepsOrderAndSkipsUnfairTasks(t *testing.T) {
	path := filepath.Join(t.TempDir(), "suite.toml")
	_ = os.WriteFile(path, []byte("name = \"suite\"\ncases = [\n  \"b__1\",\n  \"instance_future-architect__vuls-5af1a227339e46c7abf3f2815e4c636a0c01098e\",\n  \"a.2-x\",\n]\n"), 0o600)
	cases, err := readSuiteCases(path)
	if err != nil || !slices.Equal(cases, []string{"b__1", "a.2-x"}) {
		t.Fatalf("cases = %v, err = %v", cases, err)
	}
}

func TestAntigravityFitsAlpine(t *testing.T) {
	directory := t.TempDir()
	definition, script := filepath.Join(directory, "definition.toml"), filepath.Join(directory, "hooks", "lib", "agy.js")
	_ = os.MkdirAll(filepath.Dir(script), 0o700)
	_ = os.WriteFile(definition, []byte("[toolchains.node]\nminimum = \"20\"\npreferred = \"24\"\n"), 0o600)
	_ = os.WriteFile(script, []byte("return `linux_${arch}${isMusl() ? \"_musl\" : \"\"}`;"), 0o600)
	for range 2 {
		if err := fitAntigravityToAlpine(directory); err != nil {
			t.Fatal(err)
		}
	}
	if data, _ := os.ReadFile(definition); string(data) != "[toolchains.node]\nminimum = \"18\"\npreferred = \"24\"\n" {
		t.Errorf("definition = %q", data)
	}
	if data, _ := os.ReadFile(script); string(data) != "return `linux_${arch}${\"\"}`;" {
		t.Errorf("script = %q", data)
	}
}

func TestCodexFollowsCPACatalog(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" || r.URL.Query().Get("client_version") != "0.180.0" || r.Header.Get("Authorization") != "Bearer sk-secret" {
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, `{"models":[{"slug":"gpt-6.2-sol"}]}`)
	}))
	defer server.Close()
	item := task{cliVersion: "0.180.0", key: "sk-secret", cpaURL: server.URL, assignment: benchmark.Assignment{Model: "gpt-6.2-sol"}}
	if err := checkCodexCatalog(context.Background(), item); err != nil {
		t.Error(err)
	}
	item.assignment.Model = "gone"
	if err := checkCodexCatalog(context.Background(), item); err == nil {
		t.Error("a model without catalog metadata was accepted")
	}
}

func TestOnlyAntigravityKeysNameTheTask(t *testing.T) {
	for harness, want := range map[benchmark.Harness]string{benchmark.HarnessCodex: "k", benchmark.HarnessClaude: "k", benchmark.HarnessAntigravity: "k.s-0-1"} {
		if got := taskKey(task{assignment: benchmark.Assignment{Harness: harness}, key: "k"}, taskID("s:0:1")); got != want {
			t.Errorf("%s: %q", harness, got)
		}
	}
}

func TestTaskThatIgnoresItsLimitIsATimeout(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the runner needs a POSIX shell")
	}
	work := t.TempDir()
	runTools := &tools{workDir: work, margin: filepath.Join(work, "margin"), docker: "true", evals: work, suite: filepath.Join(work, "suite")}
	tests := filepath.Join(runTools.suite, "cases", "one", "tests")
	base, fix := strings.Repeat("b", 40), strings.Repeat("f", 40)
	for _, directory := range []string{runTools.secretsDir(), tests, filepath.Join(work, "tests")} {
		if err := os.MkdirAll(directory, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for path, content := range map[string]string{runTools.margin: "#!/bin/sh\nexec sleep 60\n", filepath.Join(runTools.suite, "preamble-prompt.md"): "",
		filepath.Join(filepath.Dir(tests), "prompt.md"):                                "Fix it.\n**Base commit:** `" + base + "`\n**Instance ID:** `one-" + fix + "`\n**Language:** `go`",
		filepath.Join(work, "docker"):                                                  "#!/bin/sh\n",
		filepath.Join(filepath.Dir(tests), "case.toml"):                                "image = \"tasks@sha256:" + strings.Repeat("a", 64) + "\"\n",
		filepath.Join(tests, "config.json"):                                            `{"base_commit":"` + base + `","before_repo_set_cmd":"git reset --hard ` + base + `\ngit clean -fd \ngit checkout ` + base + ` \ngit checkout ` + fix + ` -- a_test.go"}`,
		filepath.Join(work, "tests", fix+"-"+suitesCommit[:12]+"-"+sealVersion+".tar"): "tests"} {
		if err := os.WriteFile(path, []byte(content), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", work+":"+os.Getenv("PATH"))
	node, claude := nodeHosts, installHosts[benchmark.HarnessClaude]
	nodeHosts, installHosts[benchmark.HarnessClaude] = nil, nil // looking them up needs a network
	defer func() { nodeHosts, installHosts[benchmark.HarnessClaude] = node, claude }()
	// The kill comes one minute after the task's own limit.
	assignment := benchmark.Assignment{Lease: "s:0:1", Case: "one", Harness: benchmark.HarnessClaude, Model: "m", Effort: "high", TimeoutSeconds: -59}
	if result := runTools.execute(context.Background(), task{assignment: assignment, key: "k", cpaURL: "http://127.0.0.1:1"}); result.Outcome != benchmark.OutcomeInvalid || result.Reason != benchmark.ReasonTimeout {
		t.Fatalf("result = %+v", result)
	}
	prepared, err := os.ReadFile(filepath.Join(work, "runs", "s-0-1", "suite", "cases", "one", "tests", "config.json"))
	if err != nil || strings.Contains(string(prepared), "git checkout") || !strings.Contains(string(prepared), "tar -xf /tests/"+hiddenTestsFile) {
		t.Errorf("the grader does not use the saved tests: %v %s", err, prepared)
	}
	if prompt, err := os.ReadFile(filepath.Join(work, "runs", "s-0-1", "suite", "cases", "one", "prompt.md")); err != nil || strings.Contains(string(prompt), fix) ||
		!strings.Contains(string(prompt), base+"`\n**Language") {
		t.Errorf("the prompt must keep everything but the fix's commit: %v %s", err, prompt)
	}
	if eval, err := os.ReadFile(filepath.Join(work, "runs", "s-0-1", "eval.toml")); err != nil || !strings.Contains(string(eval), "retry_count = 0\n") {
		t.Errorf("the tool must not repeat tasks itself: %v %s", err, eval)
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

func TestSealScriptRemovesTheFix(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the runner needs a POSIX shell")
	}
	repository := filepath.Join(t.TempDir(), "app")
	shell := func(script string, env ...string) string {
		t.Helper()
		command := exec.Command("sh", "-c", strings.ReplaceAll(script, "/app", repository))
		command.Env = append(append(os.Environ(), "GIT_CONFIG_GLOBAL="+os.DevNull), env...)
		output, err := command.CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", err, output)
		}
		return strings.TrimSpace(string(output))
	}
	commits := strings.Fields(shell(`set -e
git init -q /app; cd /app; git config user.email a@b.c; git config user.name a
echo 1 > code; git add code; git commit -qm base; git tag v1; git rev-parse HEAD
echo 2 > code; git commit -qam fix; git tag v2; git rev-parse HEAD
git update-ref refs/remotes/origin/main HEAD; git symbolic-ref refs/remotes/origin/HEAD refs/remotes/origin/main
git remote add origin https://example.com/x; git checkout -q HEAD~1`))
	shell(sealScript, "BASE="+commits[0], "FIX="+commits[1])
	if got := shell("cd /app; git tag; git log --all --format=%s; git status --short"); got != "v1\nbase" {
		t.Errorf("repository still shows %q", got)
	}
	if err := exec.Command("git", "-C", repository, "cat-file", "-e", commits[1]).Run(); err == nil {
		t.Error("the fix can still be read")
	}
}

func TestReadHiddenTestsRejectsUnknownSetup(t *testing.T) {
	base, fix := strings.Repeat("b", 40), strings.Repeat("f", 40)
	usual := "git reset --hard " + base + `\ngit clean -fd \ngit checkout ` + base + ` \ngit checkout ` + fix + " -- "
	for setup, valid := range map[string]bool{
		usual + "a_test.go b/c.json":                       true,
		usual + "a_test.go\\nmake":                         false,
		usual + "'tests/*.go'":                             false,
		"git checkout " + fix + " -- a_test.go":            false,
		strings.ReplaceAll(usual, base, fix) + "a_test.go": false,
	} {
		path := filepath.Join(t.TempDir(), "config.json")
		if err := os.WriteFile(path, []byte(`{"base_commit":"`+base+`","before_repo_set_cmd":"`+setup+`"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, gotFix, files, err := readHiddenTests(path); (err == nil) != valid || valid && (gotFix != fix || files != "a_test.go b/c.json") {
			t.Errorf("%q: fix %q, files %q, error %v", setup, gotFix, files, err)
		}
	}
}

func TestHangingHiddenTestsAreStopped(t *testing.T) {
	output := t.TempDir()
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	working, cancel := context.WithCancel(ctx)
	defer cancel()
	go limitGrading(working, cancel, output, time.Millisecond, time.Millisecond)
	if working.Err() != nil {
		t.Fatal("a task was stopped while the model still worked")
	}
	tests := filepath.Join(output, "instances", "one", "test")
	if err := os.MkdirAll(tests, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tests, "test_stdout.txt"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	<-working.Done()
	if ctx.Err() != nil {
		t.Fatal("hanging hidden tests were not stopped")
	}
}
