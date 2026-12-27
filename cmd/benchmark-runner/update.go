package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/regexp"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
	log "github.com/sirupsen/logrus"
)

const (
	// trialTime is how long a new version has to reach CPA before the old one returns.
	trialTime = 5 * time.Minute
	// trialStarts allows for a machine restart in the middle of a trial.
	trialStarts      = 3
	downloadAttempts = 3
)

// The release build sets both. A runner without them never updates itself.
var (
	runnerVersion = "dev"
	// releaseURL is where the repository's release files are. CPA chooses the version but
	// cannot point the runner anywhere else.
	releaseURL string
)

var versionPattern = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z.-]{0,63}$`)

// trial marks a new version that has not reached CPA yet. The file outlives a crash.
type trial struct {
	Version string `json:"version"`
	Attempt int    `json:"attempt"`
	Starts  int    `json:"starts"`
}

// updater prepares the version CPA asks for beside the running one and switches to it on
// CPA's order. A version that does not reach CPA is replaced by the previous one.
type updater struct {
	directory   string
	executable  string
	wait        time.Duration
	environment []string
	// restart replaces this process with the executable. It returns only on failure.
	restart func() error

	mu     sync.Mutex
	report benchmark.UpdateReport
	trial  *trial
}

// newUpdater returns nil when this build cannot update itself. environment is what the
// runner was started with, before it dropped its token.
func newUpdater(workDir string, environment []string) (*updater, error) {
	if runnerVersion == "dev" || releaseURL == "" {
		return nil, nil
	}
	executable, err := os.Executable()
	if err == nil {
		executable, err = filepath.EvalSymlinks(executable)
	}
	if err != nil {
		return nil, fmt.Errorf("find the runner's own file: %w", err)
	}
	u := &updater{directory: filepath.Join(workDir, "updates"), executable: executable, wait: time.Minute, environment: environment}
	u.restart = func() error {
		return syscall.Exec(u.executable, append([]string{u.executable}, os.Args[1:]...), environment)
	}
	if err = os.MkdirAll(u.directory, 0o700); err != nil {
		return nil, fmt.Errorf("create the update directory: %w", err)
	}
	return u, u.load()
}

func (u *updater) load() error {
	u.trial = nil
	u.report = benchmark.UpdateReport{Platform: runtime.GOOS + "/" + runtime.GOARCH}
	var failed benchmark.UpdateReport
	if readJSON(u.path("failed.json"), &failed) == nil {
		u.report.Version, u.report.Attempt, u.report.State, u.report.Error = failed.Version, failed.Attempt, failed.State, failed.Error
	}
	var pending trial
	if readJSON(u.path("trial.json"), &pending) != nil {
		return nil
	}
	if pending.Version != runnerVersion {
		// The switch never happened, so CPA orders it again.
		return os.Remove(u.path("trial.json"))
	}
	pending.Starts++
	u.trial = &pending
	return writeJSON(u.path("trial.json"), pending)
}

func (u *updater) path(name string) string { return filepath.Join(u.directory, name) }

// status is what the next poll tells CPA. Nil means the runner cannot update itself.
func (u *updater) status() *benchmark.UpdateReport {
	if u == nil {
		return nil
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	report := u.report
	return &report
}

func (u *updater) set(order benchmark.UpdateOrder, state, problem string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.report.Version, u.report.Attempt, u.report.State, u.report.Error = order.Version, order.Attempt, state, problem
}

func (u *updater) fail(order benchmark.UpdateOrder, err error) {
	log.WithError(err).WithField("version", order.Version).Warn("runner update failed")
	u.set(order, benchmark.UpdateFailed, cleanDetail(err.Error(), filepath.Dir(u.directory)))
	if errWrite := writeJSON(u.path("failed.json"), u.status()); errWrite != nil {
		log.WithError(errWrite).Warn("failed to save the update's error")
	}
}

// follow acts on CPA's order. A successful switch replaces this process.
func (u *updater) follow(ctx context.Context, order *benchmark.UpdateOrder, idle bool) {
	if u == nil || order == nil {
		return
	}
	report := u.status()
	if report.Version != order.Version || report.Attempt != order.Attempt || report.State == "" {
		if report.State == benchmark.UpdateDownloading {
			return // the older download ends first
		}
		_ = os.Remove(u.path("failed.json"))
		u.set(*order, benchmark.UpdateDownloading, "")
		go u.prepare(ctx, *order)
		return
	}
	if order.Install && idle && report.State == benchmark.UpdateReady {
		if err := u.install(*order); err != nil {
			u.fail(*order, err)
		}
	}
}

// prepare downloads the new version, checks it against CPA's checksum and starts it once.
func (u *updater) prepare(ctx context.Context, order benchmark.UpdateOrder) {
	if !versionPattern.MatchString(order.Version) {
		u.fail(order, errors.New("CPA asked for an invalid version"))
		return
	}
	log.WithField("version", order.Version).Info("downloading a new runner version")
	path := u.path("benchmark-runner")
	address := strings.TrimRight(releaseURL, "/") + "/benchmark-runner-" + order.Version + "/benchmark-runner_" + runtime.GOOS + "_" + runtime.GOARCH
	var err error
	for attempt := range downloadAttempts {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(u.wait):
			}
		}
		if err = download(ctx, address, path, order.SHA256); err == nil {
			break
		}
	}
	if err == nil {
		err = os.Chmod(path, 0o700)
	}
	if err == nil {
		err = u.checkVersion(ctx, path, order.Version)
	}
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		u.fail(order, err)
		return
	}
	log.WithField("version", order.Version).Info("the new runner version is ready")
	u.set(order, benchmark.UpdateReady, "")
}

// checkVersion starts a downloaded runner with this runner's options, up to the point
// where its trial would begin.
func (u *updater) checkVersion(ctx context.Context, path, version string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, path, append(slices.Clone(os.Args[1:]), "--check")...)
	command.Env = u.environment
	var problems strings.Builder
	command.Stderr = &problems
	output, err := command.Output()
	if err != nil {
		return fmt.Errorf("the new version does not start: %w: %.200s", err, problems.String())
	}
	if got := strings.TrimSpace(string(output)); got != version {
		return fmt.Errorf("the new version calls itself %.80q", got)
	}
	return nil
}

// install keeps the running version as ".previous", puts the new one in its place and
// starts it in this process, so it works with any service manager and without one.
func (u *updater) install(order benchmark.UpdateOrder) error {
	log.WithField("version", order.Version).Info("switching to the new runner version")
	if err := copyFile(u.executable, u.previous()); err != nil {
		return fmt.Errorf("keep the current version: %w", err)
	}
	// The work directory may be on another disk, where a rename would not be possible.
	staged := u.executable + ".new"
	if err := copyFile(u.path("benchmark-runner"), staged); err != nil {
		return fmt.Errorf("copy the new version: %w", err)
	}
	if err := writeJSON(u.path("trial.json"), trial{Version: order.Version, Attempt: order.Attempt}); err != nil {
		return err
	}
	if err := os.Rename(staged, u.executable); err != nil {
		_ = os.Remove(u.path("trial.json"))
		return fmt.Errorf("replace the runner: %w", err)
	}
	if err := u.restart(); err != nil {
		return u.restore(err)
	}
	return nil
}

func (u *updater) previous() string { return u.executable + ".previous" }

// confirm ends the trial after the first answer from CPA.
func (u *updater) confirm() {
	if u == nil || u.trial == nil {
		return
	}
	log.WithField("version", runnerVersion).Info("the new runner version works")
	// The file goes first: a crash in between must not put a working version on trial again.
	if err := os.Remove(u.path("trial.json")); err != nil {
		log.WithError(err).Warn("failed to end the update's trial")
	}
	u.trial = nil
	_ = os.Remove(u.path("benchmark-runner"))
}

// trialEnds is when an unconfirmed version gives up. It is nil outside a trial.
func (u *updater) trialEnds() <-chan time.Time {
	if u == nil || u.trial == nil {
		return nil
	}
	return time.After(trialTime)
}

func (u *updater) startedTooOften() bool {
	return u != nil && u.trial != nil && u.trial.Starts > trialStarts
}

// rollBack returns to the previous version when a trial fails. Outside a trial it does nothing.
func (u *updater) rollBack(reason error) {
	if u == nil || u.trial == nil {
		return
	}
	u.fail(benchmark.UpdateOrder{Version: u.trial.Version, Attempt: u.trial.Attempt}, fmt.Errorf("went back to the previous version: %w", reason))
	if err := u.restore(nil); err != nil {
		log.WithError(err).Error("failed to restore the previous runner version")
		return
	}
	if err := u.restart(); err != nil {
		log.WithError(err).Error("failed to start the previous runner version")
	}
}

// restore puts the previous version's file back and returns cause.
func (u *updater) restore(cause error) error {
	if err := os.Rename(u.previous(), u.executable); err != nil {
		return errors.Join(cause, err)
	}
	return errors.Join(cause, os.Remove(u.path("trial.json")))
}

func readJSON(path string, target any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, target)
}

func writeJSON(path string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if err = os.WriteFile(path+".tmp", data, 0o600); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

// copyFile writes a complete executable copy or none.
func copyFile(source, target string) error {
	data, err := os.ReadFile(source)
	if err != nil {
		return err
	}
	if err = os.WriteFile(target+".tmp", data, 0o755); err != nil {
		return err
	}
	return os.Rename(target+".tmp", target)
}
