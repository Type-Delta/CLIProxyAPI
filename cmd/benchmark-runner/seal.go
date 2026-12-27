package main

import (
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

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/MoeForge/moego/regexp"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
	log "github.com/sirupsen/logrus"
)

const (
	// sealVersion is part of the suite revision. Raise it when a change here can move scores.
	sealVersion     = "3"
	sealedImageName = "cpa-benchmark-task"
	hiddenTestsFile = "hidden-tests.tar"
	// sealTimeout covers downloading a published image, which can take minutes.
	sealTimeout = 30 * time.Minute
)

// unfairCases cannot be passed from the prompt alone. Their tests need something the prompt
// does not ask for, or fail with the published fix as well.
var unfairCases = map[string]string{
	"instance_nodebb__nodebb-a5afad27e52fd336163063ba40dcadc80233ae10-vd59a5728dfc977f44533186ace531248c2917516":               "tests need two text keys that the prompt says to replace",
	"instance_nodebb__nodebb-0e07f3c9bace416cbab078a30eae972868c0a8a3-vf2cf3cbd463b7ad942381f1c6d077626485a1e9e":               "tests need a text key where the prompt gives only the English message",
	"instance_ansible__ansible-5f4e332e3762999d94af27746db29ff1729252c1-v0f01c69f1e2528b935359cfe578530722bca2c59":             "the grader copies the repository, so five required tests with its old path in their names never match",
	"instance_nodebb__nodebb-bd80d36e0dcf78cd4360791a82966078b3a07712-v4fbcfae8b15e4ce5d132c408bca69ebb9cf146ed":               "tests give background exports ten seconds, which a busy machine exceeds with the published fix as well",
	"instance_internetarchive__openlibrary-111347e9583372e8ef91c82e0612ea437ae3a9c9-v2d9a6c849c60ed19fd0858ce9e40b7cc8e097e59": "tests need a title that a test in the repository rejects and the prompt never mentions",
	"instance_internetarchive__openlibrary-798055d1a19b8fa0983153b709f460be97e33064-v13642507b4fc1f8d234172bf8129942da2c2ca26": "tests need an input field the prompt never names",
	"instance_qutebrowser__qutebrowser-70248f256f93ed9b1984494d0a1a919ddd774892-v2ef375ac784985212b1805e1d0431dc8f1b3c171":     "tests need an error message the prompt never gives",
	"instance_qutebrowser__qutebrowser-473a15f7908f2bb6d670b0e908ab34a28d8cf7e2-v363c8a7e5ccdf6968fc7ab84a2053ac78036691d":     "the grader requires a test that the repository expects to fail, so the published fix fails too",
	"instance_navidrome__navidrome-89b12b34bea5687c70e4de2109fd1e7330bb2ba2":                                                   "tests need the exact text of an error message the prompt only describes",
	"instance_protonmail__webclients-6e1873b06df6529a469599aa1d69d3b18f7d9d37":                                                 "tests need a full stop that the prompt's exact sentence lacks, and fail in the last hour of a day",
	"instance_future-architect__vuls-a76302c11174ca081f656c63a000ffa746e350af":                                                 "the fix needs a newer library, which a task without Internet access cannot download",
	"instance_future-architect__vuls-5af1a227339e46c7abf3f2815e4c636a0c01098e":                                                 "tests call a function with a parameter the prompt rules out",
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
// Docker --add-host options, and the only addresses it can reach. The published fixes are on
// GitHub, its mirrors and the package registries of each language, so blocking known sites
// one by one does not keep a model from them.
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

// sealedCase is a task whose image no longer contains the published fix.
type sealedCase struct {
	source string // image named by the task
	image  string // the same image without the fix in its Git history
	fix    string // commit that solves the task
	tests  string // archive of the hidden tests, taken before the history was removed
}

var (
	// The task ID in the prompt contains the commit that solves the task.
	taskIDPattern    = regexp.MustCompile(`(?m)^\*\*Instance ID:\*\*.*\n?`)
	caseImagePattern = regexp.MustCompile(`(?m)^image = "([A-Za-z0-9._/-]+@sha256:[0-9a-f]{64})"$`)
	// Every task prepares its repository with these four commands. Another shape must fail
	// here, because the saved tests replace all of them.
	setupPattern = regexp.MustCompile(`^git reset --hard ([0-9a-f]{40})\s*\ngit clean -fd\s*\ngit checkout ([0-9a-f]{40})\s*\ngit checkout ([0-9a-f]{40}) -- ([A-Za-z0-9 ._/@+-]+?)\s*$`)
)

// sealScript leaves only the history up to the task's base commit and checks that the
// fix is gone.
const sealScript = `set -eu
cd /app
[ "$(git rev-parse HEAD)" = "$BASE" ]
git cat-file -e "$FIX^{commit}"
git checkout -q --detach
git reset -q
git remote | while read -r name; do git remote remove "$name"; done
git for-each-ref --format="%(refname)" --no-merged HEAD | while read -r ref; do git update-ref --no-deref -d "$ref"; done
rm -rf .git/logs .git/ORIG_HEAD .git/FETCH_HEAD
git reflog expire --expire=now --all
git gc -q --prune=now
if git cat-file -e "$FIX" 2>/dev/null; then echo "the fix is still in the Git history" >&2; exit 1; fi`

// loginPath keeps the image's tools on PATH in login shells, which Codex CLI uses and which
// otherwise reset it.
const loginPath = `mkdir -p /etc/profile.d && printf 'export PATH="%s:$PATH"\n' "$PATH" > /etc/profile.d/benchmark-path.sh`

// alpineSetup prepares Alpine images for the CLIs, because a running task cannot reach
// Alpine's servers. It installs Node.js, which the benchmark tool would otherwise do there,
// and the C library that Antigravity CLI needs.
const alpineSetup = `--mount=type=bind,from=debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c,source=/lib/x86_64-linux-gnu,target=/mnt/glibc ` +
	`if command -v apk >/dev/null; then apk add --no-cache nodejs npm && mkdir -p /lib/x86_64-linux-gnu /lib64 && ` +
	`cp -a /mnt/glibc/. /lib/x86_64-linux-gnu/ && ln -sf /lib/x86_64-linux-gnu/ld-linux-x86-64.so.2 /lib64/ld-linux-x86-64.so.2; fi`

// seal prepares a task's image once and reuses it afterwards.
func (t *tools) seal(ctx context.Context, name string) (sealedCase, error) {
	t.sealing.Lock()
	defer t.sealing.Unlock()
	directory := filepath.Join(t.suite, "cases", name)
	definition, err := os.ReadFile(filepath.Join(directory, "case.toml"))
	if err != nil {
		return sealedCase{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, sealTimeout)
	defer cancel()
	image := caseImagePattern.FindSubmatch(definition)
	if image == nil {
		return sealedCase{}, errors.New("the task names no pinned image")
	}
	base, fix, files, err := readHiddenTests(filepath.Join(directory, "tests", "config.json"))
	if err != nil {
		return sealedCase{}, err
	}
	id := fix + "-" + suitesCommit[:12] + "-" + sealVersion
	sealed := sealedCase{source: string(image[1]), image: sealedImageName + ":" + id, fix: fix, tests: filepath.Join(t.workDir, "tests", id+".tar")}
	if _, err = os.Stat(sealed.tests); err == nil && exec.CommandContext(ctx, "docker", "image", "inspect", sealed.image).Run() == nil {
		return sealed, nil
	}
	log.WithField("case", name).Info("preparing the task image")
	// Docker Hub sometimes does not answer in time, which would otherwise cost a try.
	for try := 1; exec.CommandContext(ctx, "docker", "image", "inspect", sealed.source).Run() != nil; try++ {
		output, errPull := exec.CommandContext(ctx, "docker", "pull", "-q", sealed.source).CombinedOutput()
		if errPull == nil {
			break
		}
		if try == 4 {
			return sealedCase{}, fmt.Errorf("download the task image: %w: %.600s", errPull, output)
		}
	}
	if err = os.MkdirAll(filepath.Dir(sealed.tests), 0o700); err != nil {
		return sealedCase{}, err
	}
	temporary := sealed.tests + ".tmp"
	archive, err := os.OpenFile(temporary, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return sealedCase{}, err
	}
	// The file list is shell text from the pinned suite, which its grader runs the same way.
	extract := exec.CommandContext(ctx, "docker", "run", "--rm", "--label", containerLabel+"="+t.workDir, "--entrypoint", "sh", sealed.source,
		"-c", "cd /app && git checkout -q "+fix+" -- "+files+" && tar -cf - "+files)
	var problems strings.Builder
	extract.Stdout, extract.Stderr = archive, &problems
	err = extract.Run()
	if errClose := archive.Close(); err == nil {
		err = errClose
	}
	if err != nil {
		return sealedCase{}, fmt.Errorf("save the hidden tests: %w: %.300s", err, problems.String())
	}
	build := exec.CommandContext(ctx, "docker", "build", "-q", "-t", sealed.image, "-")
	build.Env = append(os.Environ(), "DOCKER_BUILDKIT=1") // alpineSetup needs it
	script, err := json.Marshal([]string{"sh", "-c", sealScript})
	if err != nil {
		return sealedCase{}, err
	}
	build.Stdin = strings.NewReader("FROM " + sealed.source + "\nARG BASE=" + base + " FIX=" + fix + "\nRUN " + string(script) + "\nRUN " + loginPath + "\nRUN " + alpineSetup + "\n")
	if output, errBuild := build.CombinedOutput(); errBuild != nil {
		return sealedCase{}, fmt.Errorf("remove the fix from the task image: %w: %.600s", errBuild, output)
	}
	return sealed, os.Rename(temporary, sealed.tests)
}

// readHiddenTests returns the base commit, the fix and the test files the grader takes from it.
func readHiddenTests(path string) (base, fix, files string, err error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", "", "", err
	}
	var config struct {
		Base  string `json:"base_commit"`
		Setup string `json:"before_repo_set_cmd"`
	}
	if err = json.Unmarshal(data, &config); err != nil {
		return "", "", "", fmt.Errorf("decode the task's test settings: %w", err)
	}
	match := setupPattern.FindStringSubmatch(strings.TrimSpace(config.Setup))
	if match == nil || match[1] != config.Base || match[2] != config.Base {
		return "", "", "", errors.New("the task prepares its repository in an unknown way")
	}
	return config.Base, match[3], match[4], nil
}

// useHiddenTests makes a task's grader unpack the saved tests, because the sealed image
// no longer has the commit they came from.
func (s sealedCase) useHiddenTests(tests string) error {
	archive, err := os.ReadFile(s.tests)
	if err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(tests, hiddenTestsFile), archive, 0o600); err != nil {
		return err
	}
	path := filepath.Join(tests, "config.json")
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	config := ojson.NewDoc(data)
	if err = config.Set("before_repo_set_cmd", "tar -xf /tests/"+hiddenTestsFile); err != nil {
		return err
	}
	return os.WriteFile(path, config.Bytes(), 0o600)
}
