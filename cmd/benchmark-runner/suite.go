package main

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/MoeForge/moego/base64"
	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/regexp"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
	log "github.com/sirupsen/logrus"
)

const (
	suiteName   = "deep-swe-v1.1"
	suiteRepo   = "https://github.com/datacurve-ai/deep-swe.git"
	suiteCommit = "0b9fabbb63b9104d678fe965e1632f2dd9eaa2ea"
	// sealVersion is part of the suite revision. Raise it when a change here can move scores.
	sealVersion     = "4"
	sealedImageName = "cpa-benchmark-task"
	// sealTimeout covers downloading a published image, which can take minutes.
	sealTimeout = 30 * time.Minute
	// gradingLimit ends hidden tests that hang. It is the suite's own limit.
	gradingLimit = 30 * time.Minute
)

// suiteCases are 20 of DeepSWE's 113 tasks, with the digest of each published image. Tasks
// with a known grading fault were left out first (Epoch AI's review and the suite's issue
// tracker). Of the rest, these come closest together to the full score of every model and
// effort on the official board: 1.9 points off on average.
var suiteCases = []struct{ name, digest string }{
	{"abs-module-cache-flags", "3a4d47f5281269305343c83729836ac2f3172811aee72681e472a4196178eda1"},
	{"arcane-drift-detection-baselines", "1d4ad8d6deb37c92a9bbb550cf3cc127f916e340f35f29b72948ccb571197c42"},
	{"dasel-html-document-format", "0529d5659b2d11ee76e3ba13a877043b3e43bcf123f36a840f9cf5b5ade09b78"},
	{"expr-try-catch-errors", "8fc7209012a27d12aeaa96f4bd30579442c2817c64bca45bf10e634950892486"},
	{"fastapi-implicit-head-options", "5830f3a1fca2aec058e5c0bd26c69d678f6faf9454f1051b70748b28305d888f"},
	{"goreleaser-retry-publish-auditing", "778c43a00bb317e8e0b266b212b187be7765a12dbdadde3ba2f4bceba9c40080"},
	{"helm-array-merge-strategies", "d8b573f9e37303fb1aeb03efbfbecb84be8ea2dabaefb34f09b66bb6f6c13721"},
	{"httpx-streaming-json-iteration", "47d0af14d988caa7d22b14312be2c3ee4e9ac799a5679bd83d19f298d346749d"},
	{"kea-atomic-signal-selectors", "2a3e673e71b0516d27fa3a93f094633d606f5aa6fdcb01521334cafaacd47f24"},
	{"kombu-virtual-queue-dead-lettering", "5eb0511f22a9a89db4bdf19383d3a9e6c18793c17e28cbb1c4244756ff7bb483"},
	{"kysely-window-grouping-helpers", "5129913072a3ce64024e5822a210f7930f0663931c33c09e4f1f40967ff87e09"},
	{"mobly-grouped-test-barriers", "e7f48723e4bf9244cbe5206fdcb204456383c31f43c5a16da98efadda057998f"},
	{"oxvg-structural-selector-preservation", "fd0f7e9445802ca530dc3584278203424f7f0956626a653b70a7cb51082e47f9"},
	{"prometheus-typed-label-sorting", "3139157bed16d3b4e0ecc15f9e0bead0b4f95d3beb7ffae37eeb3cb05c50cd95"},
	{"psd-tools-blend-range-api", "05d7f88b07f2420a6a5b0c2f0a3218047c2ffa07fe856358df2083958841f524"},
	{"scc-bounded-memory-spilling", "483e18c744ab845e5c776f514d4bc27f7e3ff66494f14f20173c73b065bc6f62"},
	{"termenv-preserve-ansi-resets", "555ed2efa5299b9e67a3d2ab0e443f6569dde695bffaac8a7f514b7de471e3b2"},
	{"ts-pattern-match-each", "4c4584bdfdbd898b90f3c1c011236056bc9ed82319680cca865fd9f2ca1a5126"},
	{"wasmi-trap-coredumps", "1bec57bc662b5c33289f88cb28cae2c4df07cb33cd96aff7840c77e2b0a96c10"},
	{"wazero-multi-module-snapshots", "919deb52eb7b2bf568155881aac94349d93c711c5edddeced559138bfbd3c66f"},
}

// nodeHosts serve the Node.js runtime that the benchmark tool installs for every CLI.
var nodeHosts = []string{"nodejs.org", "unofficial-builds.nodejs.org"}

// installHosts are where each CLI is downloaded from inside the task container.
var installHosts = map[benchmark.Harness][]string{
	benchmark.HarnessClaude:      {"registry.npmjs.org"},
	benchmark.HarnessCodex:       {"registry.npmjs.org"},
	benchmark.HarnessAntigravity: {"antigravity-cli-auto-updater-974169037036.us-central1.run.app", "storage.googleapis.com"},
}

// allowedHosts lists the only names a task container can resolve and connect to, also as
// Docker --add-host options, and the only addresses it can reach. CPA comes first: the others
// close once the CLI is installed and calls it. The reference solutions are on GitHub and its
// mirrors, so blocking known sites one by one does not keep a model from them.
func allowedHosts(ctx context.Context, harness benchmark.Harness, cpaURL string) (options, names, addresses string, err error) {
	address, err := url.Parse(cpaURL)
	if err != nil {
		return "", "", "", err
	}
	for _, host := range slices.Concat([]string{address.Hostname()}, nodeHosts, installHosts[harness]) {
		names += "," + host
		if net.ParseIP(host) != nil {
			addresses += " " + host
			continue
		}
		found, err := net.DefaultResolver.LookupIP(ctx, "ip4", host)
		if err != nil {
			return "", "", "", fmt.Errorf("look up a server the task needs: %w", err)
		}
		options += " --add-host " + host + ":" + found[0].String()
		addresses += " " + found[0].String()
	}
	return options, strings.TrimPrefix(names, ","), addresses, nil
}

// suiteCase is one task as its own files describe it.
type suiteCase struct {
	name      string
	title     string
	project   string // repository name, which its published package usually shares
	base      string // commit the task starts from
	source    string // published image
	image     string // the same image, prepared for the CLIs
	directory string
}

var casePattern = regexp.MustCompile(`(?m)^(display_title|repository_url|base_commit_hash|docker_image) = "((?:[^"\\]|\\.)*)"$`)

// readCase reads a task's settings. The image digest is pinned here, because a tag can move.
func (t *tools) readCase(name string) (suiteCase, error) {
	index := slices.IndexFunc(suiteCases, func(entry struct{ name, digest string }) bool { return entry.name == name })
	if index < 0 {
		return suiteCase{}, fmt.Errorf("unknown task %q", name)
	}
	item := suiteCase{name: name, directory: filepath.Join(t.suite, name)}
	data, err := os.ReadFile(filepath.Join(item.directory, "task.toml"))
	if err != nil {
		return suiteCase{}, fmt.Errorf("read the task: %w", err)
	}
	fields := make(map[string]string)
	for _, match := range casePattern.FindAllStringSubmatch(string(data), -1) {
		var value string
		if err = json.Unmarshal([]byte(`"`+match[2]+`"`), &value); err != nil {
			return suiteCase{}, fmt.Errorf("read %s of task %s: %w", match[1], name, err)
		}
		fields[match[1]] = value
	}
	repository, _, tagged := strings.Cut(fields["docker_image"], ":")
	item.title, item.base = fields["display_title"], fields["base_commit_hash"]
	item.project = strings.TrimSuffix(filepath.Base(fields["repository_url"]), ".git")
	if !tagged || !commitPattern.MatchString(item.base) || item.title == "" || fields["repository_url"] == "" {
		return suiteCase{}, fmt.Errorf("task %s has unknown settings", name)
	}
	digest := suiteCases[index].digest
	item.source = repository + "@sha256:" + digest
	item.image = sealedImageName + ":" + digest[:12] + "-" + sealVersion
	return item, nil
}

var commitPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)

// loginPath keeps the image's tools on PATH in login shells, which Codex CLI uses and which
// otherwise reset it.
const loginPath = `mkdir -p /etc/profile.d && printf 'export PATH="%s:$PATH"\n' "$PATH" > /etc/profile.d/benchmark-path.sh`

// seal prepares a task's image once and reuses it afterwards.
func (t *tools) seal(ctx context.Context, item suiteCase) error {
	t.sealing.Lock()
	defer t.sealing.Unlock()
	ctx, cancel := context.WithTimeout(ctx, sealTimeout)
	defer cancel()
	exists := func(image string) bool {
		return exec.CommandContext(ctx, "docker", "image", "inspect", image).Run() == nil
	}
	// Grading needs the published image too.
	if exists(item.image) && exists(item.source) {
		return nil
	}
	log.WithField("case", item.name).Info("preparing the task image")
	// A registry sometimes does not answer in time, which would otherwise cost a try.
	for try := 1; !exists(item.source); try++ {
		output, err := exec.CommandContext(ctx, "docker", "pull", "-q", item.source).CombinedOutput()
		if err == nil {
			break
		}
		if try == 4 || ctx.Err() != nil {
			return fmt.Errorf("download the task image: %w: %.600s", err, output)
		}
	}
	build := exec.CommandContext(ctx, "docker", "build", "-q", "-t", item.image, "-")
	build.Stdin = strings.NewReader("FROM " + item.source + "\nRUN " + loginPath + "\n")
	if output, err := build.CombinedOutput(); err != nil {
		return fmt.Errorf("prepare the task image: %w: %.600s", err, output)
	}
	return nil
}

// write lays the task out for the benchmark tool. Its test step only prints the model's
// commits as a patch, so the hidden tests never enter the container the model works in.
func (c suiteCase) write(suite string) error {
	prompt, err := os.ReadFile(filepath.Join(c.directory, "instruction.md"))
	if err != nil {
		return fmt.Errorf("read the prompt: %w", err)
	}
	directory := filepath.Join(suite, "cases", c.name)
	if err = os.MkdirAll(filepath.Join(directory, "tests"), 0o700); err != nil {
		return err
	}
	for path, content := range map[string]string{
		filepath.Join(suite, "suite.toml"):    fmt.Sprintf("kind = \"test_suite\"\nname = %q\ncases = [%q]\n", suiteName, c.name),
		filepath.Join(directory, "prompt.md"): string(prompt),
		filepath.Join(directory, "case.toml"): fmt.Sprintf("kind = \"test_case\"\nname = %q\ndescription = %q\nimage = %q\nagent_cwd = \"/app\"\ntest_cwd = \"/\"\ntest_timeout_seconds = 300\n",
			c.name, suiteName, c.source),
		filepath.Join(directory, "tests", "test.sh"): "#!/bin/bash\nset -euo pipefail\ncd /app\ngit -c safe.directory=/app diff --binary " + c.base + " HEAD | base64\n",
	} {
		if err = os.WriteFile(path, []byte(content), 0o700); err != nil {
			return err
		}
	}
	return nil
}

// gradeScript unpacks the tests and the patch from its input. Only the reward reaches the
// output, so nothing the tests print can be mistaken for it.
const gradeScript = `mkdir -p /logs/verifier && tar -xf - -C / || exit 1
bash /tests/test.sh >&2 </dev/null
cat /logs/verifier/reward.json`

// grade applies the model's commits to a fresh copy of the published image and runs the
// suite's own hidden tests there without a network, as the suite prescribes.
func (t *tools) grade(ctx context.Context, item suiteCase, id, directory string) (passed bool, detail string, err error) {
	paths, _ := filepath.Glob(filepath.Join(directory, "output", "instances", "*", "test", "test_stdout.txt"))
	if len(paths) != 1 {
		return false, "", errors.New("the model's commits were not found")
	}
	encoded, err := os.ReadFile(paths[0])
	if err != nil {
		return false, "", err
	}
	patch, err := base64.StdEncoding.DecodeString(string(encoded))
	if err != nil {
		return false, "", fmt.Errorf("read the model's commits: %w", err)
	}
	if err = os.WriteFile(filepath.Join(directory, "model.patch"), patch, 0o600); err != nil {
		return false, "", err
	}
	if len(patch) == 0 {
		return false, "the model committed no changes", nil
	}
	var input bytes.Buffer
	archive := tar.NewWriter(&input)
	add := func(name string, content []byte) error {
		if errHeader := archive.WriteHeader(&tar.Header{Name: name, Mode: 0o755, Size: int64(len(content))}); errHeader != nil {
			return errHeader
		}
		_, errWrite := archive.Write(content)
		return errWrite
	}
	tests, err := os.ReadDir(filepath.Join(item.directory, "tests"))
	if err != nil {
		return false, "", err
	}
	for _, entry := range tests {
		content, errRead := os.ReadFile(filepath.Join(item.directory, "tests", entry.Name()))
		if errRead == nil {
			errRead = add("tests/"+entry.Name(), content)
		}
		if errRead != nil {
			return false, "", fmt.Errorf("prepare the hidden tests: %w", errRead)
		}
	}
	if err = errors.Join(add("logs/artifacts/model.patch", patch), archive.Close()); err != nil {
		return false, "", err
	}
	logFile, err := os.OpenFile(filepath.Join(directory, "grading.log"), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return false, "", err
	}
	defer func() { _ = logFile.Close() }()
	ctx, cancel := context.WithTimeout(ctx, gradingLimit)
	defer cancel()
	command := exec.CommandContext(ctx, "docker", "run", "-i", "--rm", "--label", containerLabel+"="+t.workDir, "--label", containerLabel+"-task="+id,
		"--network", "none", "--cpus", taskCPUs, "--memory", t.memory, "--entrypoint", "bash", item.source, "-c", gradeScript)
	command.Stdin, command.Stderr = &input, logFile
	output, err := command.Output()
	if ctx.Err() != nil {
		return false, "", fmt.Errorf("the hidden tests did not finish: %w", ctx.Err())
	}
	if err != nil {
		return false, "", fmt.Errorf("the hidden tests gave no result: %w", err)
	}
	var reward struct {
		Reward      *float64 `json:"reward"`
		ApplyFailed int      `json:"apply_failed"`
		NewPassed   int      `json:"f2p_passed"`
		NewTotal    int      `json:"f2p_total"`
		OldPassed   int      `json:"p2p_passed"`
		OldTotal    int      `json:"p2p_total"`
	}
	if err = json.Unmarshal(output, &reward); err != nil || reward.Reward == nil {
		return false, "", fmt.Errorf("the hidden tests gave an unknown result: %.200s", output)
	}
	if *reward.Reward == 1 {
		return true, "", nil
	}
	if reward.ApplyFailed != 0 {
		return false, "the model's changes could not be applied", nil
	}
	return false, fmt.Sprintf("%d of %d new tests and %d of %d existing tests passed", reward.NewPassed, reward.NewTotal, reward.OldPassed, reward.OldTotal), nil
}
