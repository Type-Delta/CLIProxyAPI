package main

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
	log "github.com/sirupsen/logrus"
)

type runner struct {
	client    *client
	tools     *tools
	host      string
	cpaURL    string
	resources *resourceSampler
	updates   *updater

	setID    string
	key      string
	versions map[benchmark.Harness]string
	active   map[string]context.CancelFunc
	// finished gets each lease once CPA has its result.
	finished chan string
	tasks    sync.WaitGroup
	logs     *logUploader
}

// loop polls until ctx ends, then stops running tasks. CPA repeats them later.
func (r *runner) loop(ctx context.Context) error {
	taskCtx, stopTasks := context.WithCancel(context.WithoutCancel(ctx))
	defer r.tasks.Wait()
	defer stopTasks()
	logCtx, stopLogs := context.WithCancel(ctx)
	defer stopLogs()
	r.logs = &logUploader{client: r.client, workDir: r.tools.workDir, wake: make(chan struct{}, 1),
		active: make(map[string]bool), keys: make(map[string]string)}
	go r.logs.run(logCtx)
	backoff := pollInterval
	timer := time.NewTimer(0)
	defer timer.Stop()
	trialEnds := r.updates.trialEnds()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-trialEnds:
			if r.updates.trial != nil {
				return errors.New("the new version could not reach CPA")
			}
			trialEnds = nil
			continue
		case lease := <-r.finished:
			delete(r.active, lease)
			r.resources.untrackTask(lease)
			timer.Reset(0)
			continue
		case <-timer.C:
		}
		if err := r.poll(ctx, taskCtx); err != nil {
			if errors.Is(err, errUnauthorized) {
				return err
			}
			log.WithError(err).Warn("failed to poll CPA")
			backoff = min(backoff*2, maxPollBackoff)
		} else {
			backoff = pollInterval
		}
		timer.Reset(backoff)
	}
}

// deliver retries until CPA has the result, because a lost one repeats the task.
// Polling goes on meanwhile, so CPA keeps the other tasks' key alive.
func (r *runner) deliver(ctx context.Context, result report) {
	for wait := time.Second; ; wait = min(wait*2, time.Minute) {
		err := r.client.report(ctx, result)
		if err == nil || errors.Is(err, errUnauthorized) || ctx.Err() != nil {
			break
		}
		log.WithError(err).Warn("failed to report a result")
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
	log.WithFields(log.Fields{"lease": result.Lease, "outcome": result.Outcome, "reason": result.Reason}).Info("task finished")
}

func (r *runner) poll(ctx, taskCtx context.Context) error {
	resources, resourceErr, token := r.resources.snapshot()
	request := benchmark.PollRequest{Host: r.host, Version: runnerVersion, SuiteRevision: r.tools.suiteRevision(), Cases: r.tools.cases, CaseTitles: r.tools.titles,
		SetID: r.setID, Running: make([]string, 0, len(r.active)), FreeSlots: maxRunningTasks - len(r.active),
		MeasuresResources: true, Resources: resources, ResourceError: resourceErr, Update: r.updates.status()}
	for lease := range r.active {
		request.Running = append(request.Running, lease)
	}
	response, err := r.client.poll(ctx, request)
	if err != nil {
		return err
	}
	r.resources.acknowledge(token)
	r.updates.confirm()
	for _, lease := range response.Cancel {
		if cancel := r.active[lease]; cancel != nil {
			log.WithField("lease", lease).Info("stopping task")
			cancel()
		}
	}
	if response.Key != "" {
		r.key = response.Key
	}
	if response.SetID != r.setID {
		r.setID = response.SetID
		r.versions = r.tools.loadVersions(r.setID)
	}
	for _, assignment := range response.Assignments {
		version, resolved := r.versions[assignment.Harness]
		if !resolved {
			version, err = latestCLIVersion(ctx, assignment.Harness)
			if err != nil {
				log.WithError(err).Warn("failed to look up the newest CLI; the task will install the latest itself")
				version = "latest"
			} else {
				r.versions[assignment.Harness] = version
				r.tools.saveVersions(r.setID, r.versions)
			}
			log.WithFields(log.Fields{"harness": assignment.Harness, "version": version}).Info("using CLI version")
		}
		r.start(taskCtx, assignment, version)
	}
	r.updates.follow(ctx, response.Update, len(r.active) == 0)
	return nil
}

func (r *runner) start(ctx context.Context, assignment benchmark.Assignment, version string) {
	taskCtx, cancel := context.WithCancel(ctx)
	r.active[assignment.Lease] = cancel
	r.resources.trackTask(assignment.Lease)
	task := task{assignment: assignment, cliVersion: version, key: r.key, cpaURL: r.cpaURL}
	log.WithFields(log.Fields{"lease": assignment.Lease, "model": assignment.Model, "effort": assignment.Effort, "case": assignment.Case}).Info("task started")
	id := taskID(assignment.Lease)
	r.logs.begin(id)
	r.tasks.Go(func() {
		defer cancel()
		r.deliver(ctx, r.tools.execute(taskCtx, task))
		r.logs.finish(id, task.key)
		select {
		case r.finished <- assignment.Lease:
		case <-ctx.Done():
		}
	})
}
