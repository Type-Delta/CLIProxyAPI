package main

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/regexp"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
	log "github.com/sirupsen/logrus"
)

// The benchmark itself is pinned so scores stay comparable over time. Changing
// any of these starts a new history, because they are part of the suite revision.
const (
	marginVersion  = "v0.5.6"
	evalsCommit    = "d0d31c2bcc04e4547c57a0eb57eb09aa9ef6c7eb"
	suitesCommit   = "93cedb24023ea117493bfd52f9bae70290a7e193"
	suiteName      = "swe-bench-pro-curated-50"
	evalsRepo      = "https://github.com/Margin-Lab/evals.git"
	suitesRepo     = "https://github.com/Margin-Lab/swe-suites.git"
	marginDownload = "https://github.com/Margin-Lab/evals/releases/download/" + marginVersion
	containerLabel = "cpa-benchmark-runner"
)

var marginChecksums = map[string]string{
	"linux_amd64":  "7361f6ef35e538827acc06f92b0e3572242b07bef984802110fabcbc20bdc321",
	"linux_arm64":  "fde39e8a876a1aebcbb83419347a50d0efa6af5a16b87b68b8bbc91f1a1849f8",
	"darwin_amd64": "5fb5d72f67ce4cb1ce7ba5c72f935c4e07431e911619c84930a95b17af703e58",
	"darwin_arm64": "85831ce011a202e8b1e86d1ed83a2b2071616f3c07a877ef11cc93a270ad1250",
}

type tools struct {
	workDir   string
	margin    string
	docker    string
	dockerCLI string
	dockerVM  bool
	evals     string
	suite     string
	cases     []string
	titles    map[string]string
	sealing   sync.Mutex
}

func (t *tools) suiteRevision() string {
	return fmt.Sprintf("%s@%.12s+evals@%.12s+margin@%s+sealed@%s", suiteName, suitesCommit, evalsCommit, marginVersion, sealVersion)
}

// secretsDir holds the benchmark key for running tasks only.
func (t *tools) secretsDir() string { return filepath.Join(t.workDir, "secrets") }

// setVersions fixes the CLI versions of one set, also across runner restarts.
type setVersions struct {
	SetID    string                       `json:"set_id"`
	Versions map[benchmark.Harness]string `json:"versions"`
}

// loadVersions returns the versions chosen for a set. A new set starts empty, so it
// gets the newest CLIs.
func (t *tools) loadVersions(setID string) map[benchmark.Harness]string {
	var saved setVersions
	data, err := os.ReadFile(filepath.Join(t.workDir, "versions.json"))
	if err != nil || json.Unmarshal(data, &saved) != nil || saved.SetID != setID || saved.Versions == nil {
		return make(map[benchmark.Harness]string)
	}
	return saved.Versions
}

func (t *tools) saveVersions(setID string, versions map[benchmark.Harness]string) {
	data, err := json.Marshal(setVersions{SetID: setID, Versions: versions})
	if err == nil {
		err = os.WriteFile(filepath.Join(t.workDir, "versions.json"), data, 0o600)
	}
	if err != nil {
		log.WithError(err).Warn("failed to save the CLI versions")
	}
}

func prepareTools(ctx context.Context, workDir, memory string) (*tools, error) {
	dockerCLI, err := exec.LookPath("docker")
	if err != nil {
		return nil, fmt.Errorf("docker is required: %w", err)
	}
	if _, err = exec.LookPath("git"); err != nil {
		return nil, fmt.Errorf("git is required: %w", err)
	}
	if output, errInfo := limitedOutput(ctx, resourceCommandTimeout, dockerCLI, "info", "--format", "{{.ServerVersion}}"); errInfo != nil {
		return nil, fmt.Errorf("docker is not usable: %w: %.300s", errInfo, output)
	}
	dockerVM, err := dockerRunsInVM(ctx, dockerCLI)
	if err != nil {
		return nil, fmt.Errorf("inspect Docker kernel: %w", err)
	}
	t := &tools{workDir: workDir, margin: filepath.Join(workDir, "bin", "margin-"+marginVersion), docker: filepath.Join(workDir, "bin", "docker-task"),
		dockerCLI: dockerCLI, dockerVM: dockerVM,
		evals: filepath.Join(workDir, "evals-"+evalsCommit[:12]), suite: filepath.Join(workDir, "suites-"+suitesCommit[:12], suiteName)}
	// A crash leaves the running tasks' key files behind.
	if err := os.RemoveAll(t.secretsDir()); err != nil {
		return nil, fmt.Errorf("remove old key files: %w", err)
	}
	for _, directory := range []string{"bin", "home", "runs", filepath.Base(t.secretsDir())} {
		if err := os.MkdirAll(filepath.Join(workDir, directory), 0o700); err != nil {
			return nil, fmt.Errorf("create work directory: %w", err)
		}
	}
	if err := t.installMargin(ctx); err != nil {
		return nil, err
	}
	if err := checkout(ctx, evalsRepo, evalsCommit, t.evals, "configs"); err != nil {
		return nil, err
	}
	if err := fitAntigravityToAlpine(filepath.Join(t.evals, "configs", "agent-definitions", string(benchmark.HarnessAntigravity))); err != nil {
		return nil, err
	}
	if err := checkout(ctx, suitesRepo, suitesCommit, filepath.Dir(t.suite), suiteName); err != nil {
		return nil, err
	}
	if err := os.WriteFile(t.docker, []byte(dockerWrapper(workDir, memory)), 0o700); err != nil {
		return nil, fmt.Errorf("write docker wrapper: %w", err)
	}
	cases, err := readSuiteCases(filepath.Join(t.suite, "suite.toml"))
	if err != nil {
		return nil, err
	}
	t.cases, t.titles = cases, readCaseTitles(t.suite, cases)
	t.removeContainers(ctx, "")
	return t, nil
}

// proxyImage checks the host names a task connects to.
const proxyImage = "gogost/gost:3.3.3@sha256:f266f957c6e4f8d433ed23202a5745fa4969d08f3f0ef034fb9357345e16ad67"

// dockerWrapper labels task containers so leftovers can be removed, limits their
// memory and the servers they can reach, runs the sealed image instead of the published
// one, and replaces the placeholder key with the real one from a private file. The key
// therefore never appears in a process list.
//
// The benchmark tool starts the task container idle ("run -d") and works in it afterwards.
// In between, a second container joins its network and limits it in two ways, following
// Harbor's egress sidecar. Routes lead only to the allowed addresses, because a model can
// know a server's IP address. A proxy then reads the host name in each connection, because
// a content network serves GitHub mirrors from the same addresses as the allowed servers.
// Inside an encrypted connection it sees only the name the connection was opened for. The
// content network itself refuses a request for another site there (Cloudflare answers 403).
// The read timeout is long because a model can think for minutes before CPA answers.
// The task has no right to change routes or rules or to send raw packets, and it loses its
// network if the proxy stops.
func dockerWrapper(workDir, memory string) string {
	labels := `--label ` + shellQuote(containerLabel+"="+workDir) + ` --label "` + containerLabel + `-task=$CPA_TASK_ID"`
	return `#!/bin/sh
set -eu
[ "${1:-}" = run ] || exec docker "$@"
shift
CPA_TASK_KEY=$(cat "$CPA_TASK_KEY_FILE")
export ` + strings.Join(keyVariables, `="$CPA_TASK_KEY" `) + `="$CPA_TASK_KEY"
unset CPA_TASK_KEY
sealed=
count=$#
while [ "$count" -gt 0 ]; do
  argument=$1
  shift
  case "$argument" in
    ` + strings.Join(keyVariables, "="+keyPlaceholder+"|") + "=" + keyPlaceholder + `) argument=${argument%%=*} ;;
    "$CPA_TASK_SOURCE_IMAGE") argument=$CPA_TASK_IMAGE sealed=1 ;;
  esac
  set -- "$@" "$argument"
  count=$((count - 1))
done
[ -n "$sealed" ] || { echo "the task did not start from its own image" >&2; exit 1; }
container=$(docker run ` + labels + ` --memory ` + shellQuote(memory) + ` --cap-drop NET_RAW --dns 127.0.0.1 $CPA_TASK_HOSTS "$@")
limit() {
  proxy=$(docker run -d ` + labels + ` --platform "linux/$(docker version --format "{{.Server.Arch}}")" --memory 128m --log-driver none --cap-add NET_ADMIN --network "container:$container" --entrypoint sh ` + proxyImage + ` -c 'cat >/tmp/proxy.yaml <<END
services:
- name: task
  addr: ":12345"
  bypass: allowed
  metadata: {so_mark: 114514}
  handler: {type: red, metadata: {readTimeout: 24h, sniffing: true, sniffing.timeout: 5s, sniffing.fallback: true}}
  listener: {type: red}
bypasses:
- name: allowed
  whitelist: true
  matchers: [$1]
END
exec gost -C /tmp/proxy.yaml' sh "$CPA_TASK_NAMES") &&
  docker exec "$proxy" sh -c 'set -eu
gateway=$(ip route | sed -n "s/^default via \([^ ]*\).*/\1/p")
for address in "$@"; do [ "$address" = "$gateway" ] || ip route replace "$address" via "$gateway"; done
ip route del default
ip -6 route del default 2>/dev/null || true
if ip route | grep -q ^default; then exit 1; fi
nft -f - <<END
table inet task {
  chain names { type nat hook output priority dstnat - 1; meta mark 114514 return; fib daddr type local return; meta l4proto tcp redirect to :12345; }
  chain others { type filter hook output priority filter; meta mark 114514 accept; fib daddr type local accept; meta l4proto != tcp reject; }
}
END
for _ in $(seq 100); do nc -z 127.0.0.1 12345 && exit; sleep 0.1; done
exit 1' sh $CPA_TASK_ADDRESSES
}
limit >&2 || { docker rm -f "$container" >&2; exit 1; }
echo "$container"
`
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", `'"'"'`) + "'"
}

// removeContainers deletes this runner's containers for one task, or all of them.
func (t *tools) removeContainers(ctx context.Context, taskID string) {
	filter := "label=" + containerLabel + "=" + t.workDir
	arguments := []string{"ps", "-aq", "--filter", filter}
	if taskID != "" {
		arguments = append(arguments, "--filter", "label="+containerLabel+"-task="+taskID)
	}
	output, err := exec.CommandContext(ctx, "docker", arguments...).Output()
	ids := strings.Fields(string(output))
	if err != nil || len(ids) == 0 {
		return
	}
	if err = exec.CommandContext(ctx, "docker", append([]string{"rm", "-f"}, ids...)...).Run(); err != nil {
		log.WithError(err).Warn("failed to remove task containers")
	}
}

func (t *tools) installMargin(ctx context.Context) error {
	if _, err := os.Stat(t.margin); err == nil {
		return nil
	}
	platform := runtime.GOOS + "_" + runtime.GOARCH
	want, supported := marginChecksums[platform]
	if !supported {
		return fmt.Errorf("the benchmark tool has no build for %s", platform)
	}
	log.WithField("version", marginVersion).Info("downloading the benchmark tool")
	archive := filepath.Join(t.workDir, "margin.tar.gz")
	defer func() { _ = os.Remove(archive) }()
	if err := download(ctx, fmt.Sprintf("%s/margin_%s_%s.tar.gz", marginDownload, marginVersion, platform), archive, want); err != nil {
		return err
	}
	return extractFile(archive, "margin", t.margin)
}

func download(ctx context.Context, url, path, wantSHA256 string) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	response, err := (&http.Client{Timeout: 10 * time.Minute}).Do(request)
	if err != nil {
		return fmt.Errorf("download %s: %w", url, err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("download %s: HTTP %d", url, response.StatusCode)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	digest := sha256.New()
	_, err = io.Copy(io.MultiWriter(file, digest), response.Body)
	if errClose := file.Close(); err == nil {
		err = errClose
	}
	if err != nil {
		return fmt.Errorf("download %s: %w", url, err)
	}
	if got := hex.EncodeToString(digest.Sum(nil)); got != wantSHA256 {
		return fmt.Errorf("download %s: checksum mismatch", url)
	}
	return nil
}

func extractFile(archive, name, target string) error {
	file, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	compressed, err := gzip.NewReader(file)
	if err != nil {
		return err
	}
	reader := tar.NewReader(compressed)
	for {
		header, errNext := reader.Next()
		if errors.Is(errNext, io.EOF) {
			return fmt.Errorf("%s is missing from the archive", name)
		}
		if errNext != nil {
			return errNext
		}
		if header.Typeflag != tar.TypeReg || strings.TrimPrefix(header.Name, "./") != name {
			continue
		}
		temporary := target + ".tmp"
		output, errOpen := os.OpenFile(temporary, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o700)
		if errOpen != nil {
			return errOpen
		}
		_, err = io.Copy(output, reader)
		if errClose := output.Close(); err == nil {
			err = errClose
		}
		if err != nil {
			return err
		}
		return os.Rename(temporary, target)
	}
}

// checkout fetches one directory of a repository at an exact commit.
func checkout(ctx context.Context, repository, commit, target, directory string) error {
	if _, err := os.Stat(filepath.Join(target, directory)); err == nil {
		return nil
	}
	log.WithFields(log.Fields{"repository": repository, "commit": commit[:12]}).Info("downloading benchmark files")
	temporary := target + ".tmp"
	if err := os.RemoveAll(temporary); err != nil {
		return err
	}
	for _, arguments := range [][]string{
		{"init", "-q", temporary},
		{"-C", temporary, "remote", "add", "origin", repository},
		{"-C", temporary, "sparse-checkout", "set", directory},
		{"-C", temporary, "fetch", "-q", "--depth", "1", "--filter=blob:none", "origin", commit},
		{"-C", temporary, "checkout", "-q", commit},
	} {
		if output, err := exec.CommandContext(ctx, "git", arguments...).CombinedOutput(); err != nil {
			return fmt.Errorf("git %s: %w: %.300s", strings.Join(arguments, " "), err, output)
		}
	}
	return os.Rename(temporary, target)
}

// fitAntigravityToAlpine changes Antigravity CLI's setup so it works in Alpine images. It
// accepts Node.js 18, the newest that Alpine 3.17 and 3.18 have, and always installs the
// glibc build, because Google no longer publishes the one for Alpine. See alpineSetup.
func fitAntigravityToAlpine(directory string) error {
	for _, change := range []struct{ file, old, new string }{
		{"definition.toml", "minimum = \"20\"", "minimum = \"18\""},
		{filepath.Join("hooks", "lib", "agy.js"), "isMusl() ? \"_musl\" : \"\"", "\"\""},
	} {
		path := filepath.Join(directory, change.file)
		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("read Antigravity's setup: %w", err)
		}
		if changed := strings.Replace(string(data), change.old, change.new, 1); changed != string(data) {
			if err = os.WriteFile(path, []byte(changed), 0o600); err != nil {
				return fmt.Errorf("change Antigravity's setup: %w", err)
			}
		}
	}
	return nil
}

var suiteCasePattern = regexp.MustCompile(`(?m)^\s*"([A-Za-z0-9._-]+)",?\s*$`)

// readSuiteCases lists the suite's tasks in order, without the unfair ones.
func readSuiteCases(path string) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read suite: %w", err)
	}
	var cases []string
	for _, match := range suiteCasePattern.FindAllStringSubmatch(string(data), -1) {
		if _, unfair := unfairCases[match[1]]; !unfair {
			cases = append(cases, match[1])
		}
	}
	if len(cases) == 0 {
		return nil, fmt.Errorf("the suite lists no tasks")
	}
	return cases, nil
}

var (
	titleMarkup         = strings.NewReplacer("**", "", "`", "")
	titleHeadingPattern = regexp.MustCompile(`(?i)^(task|(issue )?title|description)[.:]*$`)
	titleLabelPattern   = regexp.MustCompile(`(?i)^((\[bug\]:?|((issue )?title|bug( report)?|enhancement):)\s*)+`)
)

// readCaseTitles finds what each task asks for. Tasks without a title are left out.
func readCaseTitles(suite string, cases []string) map[string]string {
	titles := make(map[string]string, len(cases))
	for _, name := range cases {
		data, err := os.ReadFile(filepath.Join(suite, "cases", name, "prompt.md"))
		if err != nil {
			continue
		}
		for line := range strings.Lines(string(data)) {
			line = titleMarkup.Replace(strings.TrimLeft(strings.TrimSpace(line), "#\" "))
			// A few prompts run the description on after the title.
			line, _, _ = strings.Cut(line, "##")
			line = titleLabelPattern.ReplaceAllString(strings.Trim(line, "\" "), "")
			if line == "" || titleHeadingPattern.MatchString(line) {
				continue
			}
			titles[name] = line
			break
		}
	}
	return titles
}

var (
	npmPackages = map[benchmark.Harness]string{
		benchmark.HarnessClaude: "@anthropic-ai/claude-code",
		benchmark.HarnessCodex:  "@openai/codex",
	}
	cliVersionPattern  = regexp.MustCompile(`^\d+\.\d+\.\d+$`)
	agyReleasePattern  = regexp.MustCompile(`/antigravity-cli/(\d+\.\d+\.\d+-\d+)/`)
	antigravityRelease = "https://antigravity-cli-auto-updater-974169037036.us-central1.run.app/manifests/linux_" + runtime.GOARCH + ".json"
)

// latestCLIVersion asks each vendor's own release channel for the newest version.
func latestCLIVersion(ctx context.Context, harness benchmark.Harness) (string, error) {
	address := antigravityRelease
	if name, ok := npmPackages[harness]; ok {
		address = "https://registry.npmjs.org/" + name + "/latest"
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return "", err
	}
	response, err := (&http.Client{Timeout: 30 * time.Second}).Do(request)
	if err != nil {
		return "", err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return "", fmt.Errorf("%s returned HTTP %d", address, response.StatusCode)
	}
	var release struct {
		Version string `json:"version"`
		URL     string `json:"url"`
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err == nil {
		err = json.Unmarshal(data, &release)
	}
	if err != nil {
		return "", fmt.Errorf("read %s: %w", address, err)
	}
	if harness == benchmark.HarnessAntigravity {
		if match := agyReleasePattern.FindStringSubmatch(release.URL); match != nil {
			return match[1], nil
		}
	} else if cliVersionPattern.MatchString(release.Version) {
		return release.Version, nil
	}
	return "", fmt.Errorf("%s has no usable version", address)
}
