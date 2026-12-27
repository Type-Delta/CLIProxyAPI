// Command benchmark-runner executes CPA's coding benchmarks on a machine with
// Docker. It polls CPA for tasks, runs each one with MarginLab's open-source
// runner and the model vendor's official CLI, and reports the result.
package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	pollInterval    = 10 * time.Second
	maxPollBackoff  = 2 * time.Minute
	maxRunningTasks = 8
)

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		log.WithError(err).Error("benchmark runner stopped")
		os.Exit(1)
	}
}

func run() error {
	cacheDir, err := os.UserCacheDir()
	if err != nil {
		cacheDir = os.TempDir()
	}
	baseURL := flag.String("cpa-url", os.Getenv("CPA_URL"), "CPA base URL (or CPA_URL)")
	tokenFile := flag.String("token-file", os.Getenv("CPA_RUNNER_TOKEN_FILE"), "file holding the runner token (or CPA_RUNNER_TOKEN_FILE, or the token itself in CPA_RUNNER_TOKEN)")
	workDir := flag.String("work-dir", filepath.Join(cacheDir, "cpa-benchmark-runner"), "directory for tools, tasks and logs")
	memory := flag.String("memory", "6g", "Docker memory limit for each task")
	check := flag.Bool("check", false, "check the options, print the version and exit")
	flag.Parse()
	environment := os.Environ()

	token := strings.TrimSpace(os.Getenv("CPA_RUNNER_TOKEN"))
	if *tokenFile != "" {
		data, errRead := os.ReadFile(*tokenFile)
		if errRead != nil {
			return fmt.Errorf("read runner token: %w", errRead)
		}
		token = strings.TrimSpace(string(data))
	}
	parsed, err := url.Parse(strings.TrimRight(*baseURL, "/"))
	if err != nil || parsed.Host == "" || (parsed.Scheme != "https" && parsed.Scheme != "http") {
		return fmt.Errorf("--cpa-url must be an http or https URL")
	}
	if token == "" {
		return fmt.Errorf("a runner token is required; create one in CPA under Analytics > Benchmarks > Setup")
	}
	// Tasks never need the runner's own token.
	_ = os.Unsetenv("CPA_RUNNER_TOKEN")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	absolute, err := filepath.Abs(*workDir)
	if err != nil {
		return fmt.Errorf("resolve work directory: %w", err)
	}
	if *check {
		// An update runs this first, so everything above must work before a version goes on trial.
		fmt.Println(runnerVersion)
		return nil
	}
	updates, err := newUpdater(absolute, environment)
	if err != nil {
		return err
	}
	if updates.startedTooOften() {
		updates.rollBack(errors.New("the new version kept stopping"))
	}
	defer func() {
		if ctx.Err() == nil {
			updates.rollBack(cmp.Or(err, errors.New("the new version stopped")))
		}
	}()
	tools, err := prepareTools(ctx, absolute, *memory)
	if err != nil {
		return err
	}
	host, _ := os.Hostname()
	log.WithFields(log.Fields{"suite": tools.suiteRevision(), "tasks": len(tools.cases)}).Info("benchmark runner ready")
	resources := newResourceSampler(tools)
	stopResources := resources.start(ctx)
	defer stopResources()
	runner := &runner{client: newClient(parsed.String(), token), tools: tools, host: host, cpaURL: parsed.String(), updates: updates,
		resources: resources, active: make(map[string]context.CancelFunc), finished: make(chan string, maxRunningTasks)}
	err = runner.loop(ctx)
	return err
}
