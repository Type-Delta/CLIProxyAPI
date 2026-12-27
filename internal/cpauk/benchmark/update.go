package benchmark

import (
	"fmt"
	"strings"
	"time"

	"github.com/MoeForge/moego/regexp"
	log "github.com/sirupsen/logrus"
)

// RunnerRelease names the runner build this CPA wants, as "<version> <os>/<arch>=<sha256> ...".
// The image build sets it; other builds leave it empty and never update a runner.
var RunnerRelease string

// updateTimeout is how long an ordered install may take before CPA calls it failed. The
// runner itself goes back to its old version well before that.
const updateTimeout = 10 * time.Minute

// States of a runner update.
const (
	UpdateDownloading = "downloading"
	// UpdateReady: the new version is on the runner and waits until no run is active.
	UpdateReady      = "ready"
	UpdateInstalling = "installing"
	// UpdateFailed waits for an operator's retry or for another version.
	UpdateFailed = "failed"
)

// UpdateOrder tells the runner which version to prepare, and when to switch to it.
type UpdateOrder struct {
	Version string `json:"version"`
	SHA256  string `json:"sha256"`
	// Attempt grows with every retry, so an old failure is not taken for a new one.
	Attempt int  `json:"attempt"`
	Install bool `json:"install"`
}

// UpdateReport is the runner's progress. Runners that cannot update themselves send none.
type UpdateReport struct {
	Platform string `json:"platform"`
	Version  string `json:"version,omitempty"`
	Attempt  int    `json:"attempt,omitempty"`
	State    string `json:"state,omitempty"`
	Error    string `json:"error,omitempty"`
}

// RunnerUpdate is an unfinished or failed update.
type RunnerUpdate struct {
	Version string    `json:"version"`
	State   string    `json:"state"`
	Since   time.Time `json:"since"`
	Error   string    `json:"error,omitempty"`
	Attempt int       `json:"attempt"`
}

type release struct {
	version string
	sums    map[string]string
}

var releasePattern = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z.-]{0,63}( [a-z0-9]+/[a-z0-9]+=[0-9a-f]{64})+$`)

func parseRelease(text string) release {
	if !releasePattern.MatchString(text) {
		if text != "" {
			log.Warn("ignoring an invalid benchmark runner release")
		}
		return release{}
	}
	fields := strings.Fields(text)
	parsed := release{version: fields[0], sums: make(map[string]string, len(fields)-1)}
	for _, field := range fields[1:] {
		platform, sum, _ := strings.Cut(field, "=")
		parsed.sums[platform] = sum
	}
	return parsed
}

// updateRunnerLocked compares the polling runner with the version this CPA wants. It lets
// the runner prepare at any time, and orders the switch only while no run is active.
func (s *Service) updateRunnerLocked(request PollRequest) (order *UpdateOrder, dirty bool) {
	runner := &s.doc.Runner
	report, want := request.Update, s.release
	if runner.SelfUpdates != (report != nil) {
		runner.SelfUpdates, dirty = report != nil, true
	}
	if report == nil || want.version == "" || request.Version == want.version {
		if runner.Update != nil {
			if request.Version == runner.Update.Version {
				s.eventLocked(Event{Kind: EventRunnerUpdated, Detail: request.Version})
			}
			runner.Update, dirty = nil, true
		}
		return nil, dirty
	}
	now := s.options.Now().UTC()
	update := runner.Update
	if update == nil || update.Version != want.version {
		runner.UpdateAttempts++
		update = &RunnerUpdate{Version: want.version, State: UpdateDownloading, Since: now, Attempt: runner.UpdateAttempts}
		runner.Update, dirty = update, true
	}
	sum := want.sums[report.Platform]
	mine := report.Version == update.Version && report.Attempt == update.Attempt
	switch {
	case update.State == UpdateFailed:
		return nil, dirty
	case sum == "":
		s.failUpdateLocked("this CPA has no runner build for " + report.Platform)
		return nil, true
	case mine && report.State == UpdateFailed:
		s.failUpdateLocked(report.Error)
		return nil, true
	case update.State == UpdateInstalling && now.Sub(update.Since) > updateTimeout:
		s.failUpdateLocked("the runner did not switch to the new version")
		return nil, true
	case update.State == UpdateDownloading && mine && report.State == UpdateReady:
		update.State, update.Since, dirty = UpdateReady, now, true
	}
	if update.State == UpdateReady && s.activeLocked() == nil && len(request.Running) == 0 {
		update.State, update.Since, dirty = UpdateInstalling, now, true
	}
	return &UpdateOrder{Version: update.Version, SHA256: sum, Attempt: update.Attempt, Install: update.State == UpdateInstalling}, dirty
}

func (s *Service) failUpdateLocked(reason string) {
	text := []rune(reason)
	update := s.doc.Runner.Update
	update.State, update.Since, update.Error = UpdateFailed, s.options.Now().UTC(), string(text[:min(len(text), 300)])
	log.WithFields(log.Fields{"version": update.Version, "reason": update.Error}).Warn("benchmark runner update failed")
	s.eventLocked(Event{Kind: EventRunnerUpdateFailed, Detail: update.Error})
}

// updatingLocked reports whether the runner is being replaced, so no run may start. An
// update whose runner never came back stops counting after updateTimeout.
func (s *Service) updatingLocked(now time.Time) (updating, dirty bool) {
	update := s.doc.Runner.Update
	if update == nil || update.State != UpdateInstalling {
		return false, false
	}
	if now.Sub(update.Since) <= updateTimeout {
		return true, false
	}
	s.failUpdateLocked("the runner did not come back after installing the new version")
	return false, true
}

// RetryUpdate lets the runner try a failed update again.
func (s *Service) RetryUpdate() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if update := s.doc.Runner.Update; update == nil || update.State != UpdateFailed {
		return fmt.Errorf("%w: no runner update has failed", ErrConflict)
	}
	s.doc.Runner.Update = nil
	return s.persistLocked()
}
