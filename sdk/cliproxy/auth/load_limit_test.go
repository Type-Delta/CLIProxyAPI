package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/routing"
)

func TestLoadLimitAcquireReleaseAndPool(t *testing.T) {
	m := NewManager(nil, nil, nil)
	a := &Auth{ID: "a", Provider: "opendesign", Metadata: map[string]any{"tier": "go", "workspace_id": "team"}}
	b := &Auth{ID: "b", Provider: "opendesign", Metadata: map[string]any{"tier": "go", "workspace_id": "team"}}
	m.auths[a.ID] = a
	m.auths[b.ID] = b
	if got := m.loadLimitSettings(a); got.limit != 10 || got.poolKey != "opendesign:team" || !got.defaulted {
		t.Fatalf("settings = %+v", got)
	}
	leases := make([]*loadLimitLease, 0, 10)
	for i := 0; i < 10; i++ {
		member := a
		if i%2 != 0 {
			member = b
		}
		lease, ok := m.acquireLoadLimit(member)
		if !ok || lease == nil {
			t.Fatalf("acquire %d failed", i)
		}
		leases = append(leases, lease)
		defer lease.release()
	}
	if _, ok := m.acquireLoadLimit(b); ok {
		t.Fatal("shared pool exceeded 10")
	}
	for _, lease := range leases[1:] {
		lease.release()
	}
	status := m.loadLimitStatusForTest(a)
	if status.count != 1 || status.self != 1 {
		t.Fatalf("status = %+v", status)
	}
}

func TestLoadLimitRoutingFailoverAndRelease(t *testing.T) {
	started := make(chan string, 3)
	release := make(chan struct{})
	exec := &mockCustomErrorExecutor{identifier: "claude", executeFn: func(ctx context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
		started <- auth.ID
		select {
		case <-release:
			return cliproxyexecutor.Response{}, nil
		case <-ctx.Done():
			return cliproxyexecutor.Response{}, ctx.Err()
		}
	}}
	a, b := newIssue7521Auth("load-a"), newIssue7521Auth("load-b")
	a.Attributes[AttributeLoadLimit] = `{"max-concurrent":2}`
	a.Attributes["priority"] = "10"
	b.Attributes[AttributeLoadLimit] = `{"max-concurrent":2}`
	m := newIssue7521Manager(t, nil, exec, a, b)
	done := make(chan error, 3)
	for i := 0; i < 3; i++ {
		go func() {
			_, err := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: issue7521PoolModel}, cliproxyexecutor.Options{})
			done <- err
		}()
		id := <-started
		if i < 2 && id != a.ID || i == 2 && id != b.ID {
			t.Fatalf("pick %d = %s", i, id)
		}
	}
	close(release)
	for range 3 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	for _, auth := range []*Auth{a, b} {
		if status, _ := m.LoadLimitStatus(auth.ID); status.InFlightSelf != 0 {
			t.Fatalf("%s still in flight: %+v", auth.ID, status)
		}
	}
}

func TestLoadLimitWaitWakeAndDryRun(t *testing.T) {
	a := newIssue7521Auth("load-wait")
	a.Attributes[AttributeLoadLimit] = `{"max-concurrent":1}`
	exec := &mockCustomErrorExecutor{identifier: "claude"}
	m := newIssue7521Manager(t, nil, exec, a)
	lease, ok := m.acquireLoadLimit(a)
	if !ok {
		t.Fatal("acquire")
	}
	trace, err := m.DryRunRoute(context.Background(), routing.DryRunRequest{Model: issue7521PoolModel})
	if err != nil {
		t.Fatal(err)
	}
	if len(trace.Candidates) != 1 || trace.Candidates[0].Gate != routing.GateLoadLimit {
		t.Fatalf("trace = %+v", trace)
	}
	if status, _ := m.LoadLimitStatus(a.ID); status.InFlight != 1 {
		t.Fatalf("dry run acquired: %+v", status)
	}
	notify := m.loadLimitSignal()
	woken := make(chan error, 1)
	go func() { woken <- m.waitForLoadLimit(context.Background(), time.Second.Nanoseconds(), notify) }()
	lease.release()
	if err := <-woken; err != nil {
		t.Fatal(err)
	}
	if _, err := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: issue7521PoolModel}, cliproxyexecutor.Options{}); err != nil {
		t.Fatal(err)
	}
	if status, _ := m.LoadLimitStatus(a.ID); status.InFlight != 0 {
		t.Fatalf("leak: %+v", status)
	}
	if err := m.waitForLoadLimit(context.Background(), 0); statusCodeFromError(err) != http.StatusTooManyRequests || !strings.Contains(err.Error(), "all credentials are at their load limit") {
		t.Fatalf("budget error = %v", err)
	}
	if err := m.waitForLoadLimit(context.Background(), time.Millisecond.Nanoseconds()); statusCodeFromError(err) != http.StatusTooManyRequests {
		t.Fatalf("expired budget error = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := m.waitForLoadLimit(ctx, time.Second.Nanoseconds()); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel = %v", err)
	}
}

func TestLoadLimitExecutionWaitAndCancel(t *testing.T) {
	started := make(chan struct{}, 1)
	exec := &mockCustomErrorExecutor{identifier: "claude", executeFn: func(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
		started <- struct{}{}
		return cliproxyexecutor.Response{}, nil
	}}
	a := newIssue7521Auth("load-execution-wait")
	a.Attributes[AttributeLoadLimit] = `{"max-concurrent":1}`
	m := newIssue7521Manager(t, nil, exec, a)
	lease, ok := m.acquireLoadLimit(a)
	if !ok {
		t.Fatal("acquire")
	}
	done := make(chan error, 1)
	go func() {
		_, err := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: issue7521PoolModel}, cliproxyexecutor.Options{})
		done <- err
	}()
	lease.release()
	<-started
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	lease, ok = m.acquireLoadLimit(a)
	if !ok {
		t.Fatal("second acquire")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := m.Execute(ctx, []string{"claude"}, cliproxyexecutor.Request{Model: issue7521PoolModel}, cliproxyexecutor.Options{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel = %v", err)
	}
	lease.release()
}

func TestLoadLimitAffinityHeld(t *testing.T) {
	affinity := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &FillFirstSelector{}, TTL: time.Hour, RebindOn: SessionAffinityRebindOnQuota})
	defer affinity.Stop()
	a, b := newIssue7521Auth("load-affinity-a"), newIssue7521Auth("load-affinity-b")
	a.Attributes["priority"] = "10"
	a.Attributes[AttributeLoadLimit] = `{"max-concurrent":1}`
	m := newIssue7521Manager(t, affinity, &mockCustomErrorExecutor{identifier: "claude"}, a, b)
	ctx, holder := routing.WithTraceHolder(context.Background())
	opts := cliproxyexecutor.Options{Metadata: map[string]any{cliproxyexecutor.DerivedSessionIDMetadataKey: "load-session"}}
	first, _, err := m.pickNext(ctx, "claude", issue7521PoolModel, opts, nil)
	if err != nil || first.ID != a.ID {
		t.Fatalf("first = %v, %v", first, err)
	}
	lease, ok := m.acquireLoadLimit(a)
	if !ok {
		t.Fatal("acquire")
	}
	defer lease.release()
	second, _, err := m.pickNext(ctx, "claude", issue7521PoolModel, opts, nil)
	if err != nil || second.ID != b.ID || holder.Last().Affinity.State != routing.AffinityHeld {
		t.Fatalf("second = %v, trace = %+v, err = %v", second, holder.Last(), err)
	}
}

func TestLoadLimitExplicitOverrideAndWaitCancellation(t *testing.T) {
	m := NewManager(nil, nil, nil)
	limit := 1
	a := &Auth{ID: "a", Provider: "opendesign", Metadata: map[string]any{"tier": "max", "workspace_id": "team", AttributeLoadLimit: map[string]any{"max-concurrent": limit}}}
	lease, ok := m.acquireLoadLimit(a)
	if !ok || lease == nil {
		t.Fatal("acquire failed")
	}
	defer lease.release()
	if got := m.loadLimitSettings(a); got.limit != 1 || got.defaulted {
		t.Fatalf("explicit settings = %+v", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := m.waitForLoadLimit(ctx, time.Second.Nanoseconds()); err != context.Canceled {
		t.Fatalf("wait error = %v", err)
	}
}

func TestLoadLimitPoolChangeAndHotReload(t *testing.T) {
	m := NewManager(nil, nil, nil)
	a := &Auth{ID: "pool-change", Provider: "opendesign", Status: StatusActive, Metadata: map[string]any{"tier": "go", "workspace_id": "old"}}
	if _, err := m.Register(WithSkipPersist(context.Background()), a); err != nil {
		t.Fatal(err)
	}
	lease, ok := m.acquireLoadLimit(a)
	if !ok {
		t.Fatal("initial acquire")
	}
	b := a.Clone()
	b.Metadata["workspace_id"] = "new"
	b.Metadata[AttributeLoadLimit] = map[string]any{"max_concurrent": 1}
	if _, err := m.Update(WithSkipPersist(context.Background()), b); err != nil {
		t.Fatal(err)
	}
	newLease, ok := m.acquireLoadLimit(b)
	if !ok {
		t.Fatal("new pool acquire")
	}
	if _, ok := m.acquireLoadLimit(b); ok {
		t.Fatal("new limit ignored")
	}
	lease.release()
	if count, _, _ := m.loadLimits.count("opendesign:old", a.ID); count != 0 {
		t.Fatalf("old pool count = %d", count)
	}
	if count, _, _ := m.loadLimits.count("opendesign:new", a.ID); count != 1 {
		t.Fatalf("new pool count = %d", count)
	}
	newLease.release()
	newLease.release()
	if count, _, _ := m.loadLimits.count("opendesign:new", a.ID); count != 0 {
		t.Fatalf("double release: %d", count)
	}
}

func TestLoadLimitIndependentWorkspacesAndExplicitMember(t *testing.T) {
	m := NewManager(nil, nil, nil)
	a := &Auth{ID: "pool-a", Provider: "opendesign", Status: StatusActive, Metadata: map[string]any{"tier": "go", "workspace_id": "same", AttributeLoadLimit: map[string]any{"max_concurrent": 1}}}
	b := &Auth{ID: "pool-b", Provider: "opendesign", Status: StatusActive, Metadata: map[string]any{"tier": "go", "workspace_id": "other"}}
	m.auths[a.ID], m.auths[b.ID] = a, b
	first, ok := m.acquireLoadLimit(a)
	if !ok {
		t.Fatal("first acquire")
	}
	defer first.release()
	if _, ok := m.acquireLoadLimit(a); ok {
		t.Fatal("member exceeded explicit limit")
	}
	other, ok := m.acquireLoadLimit(b)
	if !ok {
		t.Fatal("other workspace blocked")
	}
	other.release()
	home := &Auth{ID: "home-only", Provider: "opendesign", Metadata: map[string]any{"tier": "go", "workspace_id": "unknown"}}
	if got := m.loadLimitPoolLimit(m.loadLimitSettings(home), home); got != 10 {
		t.Fatalf("Home limit = %d, want 10", got)
	}
}

func TestLoadLimitStreamRelease(t *testing.T) {
	for _, mode := range []string{"complete", "error", "disconnect"} {
		t.Run(mode, func(t *testing.T) {
			m := NewManager(nil, nil, nil)
			a := &Auth{ID: mode, Provider: "claude", Metadata: map[string]any{AttributeLoadLimit: map[string]any{"max_concurrent": 1}}}
			lease, ok := m.acquireLoadLimit(a)
			if !ok {
				t.Fatal("acquire")
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			chunks := make(chan cliproxyexecutor.StreamChunk, 1)
			wrapped := wrapLoadLimitStreamResult(ctx, &cliproxyexecutor.StreamResult{Chunks: chunks}, lease)
			switch mode {
			case "complete":
				close(chunks)
			case "error":
				chunks <- cliproxyexecutor.StreamChunk{Err: errors.New("stream failed")}
				close(chunks)
			case "disconnect":
				cancel()
				close(chunks)
			}
			for range wrapped.Chunks {
			}
			if count, _, _ := m.loadLimits.count("auth:"+a.ID, a.ID); count != 0 {
				t.Fatalf("in flight = %d", count)
			}
		})
	}
}

func TestLoadLimitExecutionStreamRelease(t *testing.T) {
	for _, mode := range []string{"complete", "error", "disconnect"} {
		t.Run(mode, func(t *testing.T) {
			chunks := make(chan cliproxyexecutor.StreamChunk, 2)
			chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"message_start\"}\n\n")}
			exec := &customStreamMockExecutor{identifier: "claude", streamFn: func(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
				return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
			}}
			a := newIssue7521Auth("load-stream-" + mode)
			a.Attributes[AttributeLoadLimit] = `{"max-concurrent":1}`
			m := newIssue7521Manager(t, nil, exec, a)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			result, err := m.ExecuteStream(ctx, []string{"claude"}, cliproxyexecutor.Request{Model: issue7521PoolModel}, cliproxyexecutor.Options{Stream: true})
			if err != nil {
				t.Fatal(err)
			}
			<-result.Chunks
			switch mode {
			case "error":
				chunks <- cliproxyexecutor.StreamChunk{Err: errors.New("stream failed")}
			case "disconnect":
				cancel()
			}
			close(chunks)
			for range result.Chunks {
			}
			if status, _ := m.LoadLimitStatus(a.ID); status.InFlightSelf != 0 {
				t.Fatalf("stream leak: %+v", status)
			}
		})
	}
}

func TestLoadLimitExecuteFailureAndRetryRelease(t *testing.T) {
	for _, retry := range []bool{false, true} {
		t.Run(fmt.Sprintf("retry_%t", retry), func(t *testing.T) {
			a, b := newIssue7521Auth("load-fail-a"), newIssue7521Auth("load-fail-b")
			a.Attributes[AttributeLoadLimit], b.Attributes[AttributeLoadLimit] = `{"max-concurrent":1}`, `{"max-concurrent":1}`
			a.Attributes["priority"] = "10"
			exec := &mockCustomErrorExecutor{identifier: "claude", executeFn: func(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
				if auth.ID == a.ID {
					return cliproxyexecutor.Response{}, &Error{Message: "failed", HTTPStatus: http.StatusServiceUnavailable}
				}
				return cliproxyexecutor.Response{}, nil
			}}
			auths := []*Auth{a}
			if retry {
				auths = append(auths, b)
			}
			m := newIssue7521Manager(t, nil, exec, auths...)
			m.SetRetryConfig(0, 0, 0)
			_, err := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: issue7521PoolModel}, cliproxyexecutor.Options{})
			if retry && err != nil || !retry && err == nil {
				t.Fatalf("error = %v", err)
			}
			for _, auth := range auths {
				if status, _ := m.LoadLimitStatus(auth.ID); status.InFlightSelf != 0 {
					t.Fatalf("leaked %s: %+v", auth.ID, status)
				}
			}
		})
	}
}

type loadLimitTestStatus struct{ count, self int }

func (m *Manager) loadLimitStatusForTest(auth *Auth) loadLimitTestStatus {
	settings := m.loadLimitSettings(auth)
	count, self, _ := m.loadLimits.count(settings.poolKey, auth.ID)
	return loadLimitTestStatus{count: count, self: self}
}

// The slot guards upstream concurrency, so it must be released once the upstream
// stream ends even when the consumer has stopped reading and never cancels.
func TestLoadLimitStreamReleasesWhenUpstreamEndsWithoutConsumer(t *testing.T) {
	m := NewManager(nil, nil, nil)
	a := &Auth{ID: "stalled", Provider: "claude", Metadata: map[string]any{AttributeLoadLimit: map[string]any{"max_concurrent": 1}}}
	lease, ok := m.acquireLoadLimit(a)
	if !ok {
		t.Fatal("acquire")
	}
	chunks := make(chan cliproxyexecutor.StreamChunk, 2)
	chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: one")}
	chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: two")}
	close(chunks)
	wrapped := wrapLoadLimitStreamResult(context.Background(), &cliproxyexecutor.StreamResult{Chunks: chunks}, lease)

	released := make(chan struct{})
	go func() {
		for {
			if count, _, _ := m.loadLimits.count("auth:"+a.ID, a.ID); count == 0 {
				close(released)
				return
			}
			select {
			case <-time.After(time.Millisecond):
			case <-t.Context().Done():
				return
			}
		}
	}()
	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("slot still held after upstream ended while the consumer stalled")
	}
	// The consumer still receives every chunk afterwards.
	var got []string
	for chunk := range wrapped.Chunks {
		got = append(got, string(chunk.Payload))
	}
	if strings.Join(got, ",") != "data: one,data: two" {
		t.Fatalf("chunks = %v", got)
	}
}

// Reselection after a lost slot race must reuse the round's wait budget instead
// of starting a new one.
func TestLoadLimitWaitBudgetIsFixedPerRound(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(1, 30*time.Second, 0)
	ctx := m.withLoadLimitDeadline(context.Background())
	first, _ := ctx.Value(loadLimitDeadlineKey{}).(time.Time)
	if again := m.withLoadLimitDeadline(ctx); again.Value(loadLimitDeadlineKey{}).(time.Time) != first {
		t.Fatal("deadline was restarted")
	}
	expired := context.WithValue(context.Background(), loadLimitDeadlineKey{}, timeNow().Add(-time.Second))
	if budget := m.loadLimitWaitBudget(expired); budget > 0 {
		t.Fatalf("budget = %v, want exhausted", budget)
	}
	err := m.waitForLoadLimit(expired, m.loadLimitWaitBudget(expired).Nanoseconds())
	var loadErr *Error
	if !errors.As(err, &loadErr) || loadErr.HTTPStatus != http.StatusTooManyRequests || !strings.Contains(loadErr.Message, "load limit") {
		t.Fatalf("wait error = %v, want 429 load limit", err)
	}
}

// Reloading to an empty credential set must wake load-limit waiters so they
// reselect and observe the removal instead of sleeping until their deadline.
func TestLoadLimitEmptyReloadWakesWaiters(t *testing.T) {
	m := NewManager(newMemoryAuthTestStore(), nil, nil)
	notify := m.loadLimitSignal()
	if errLoad := m.Load(context.Background()); errLoad != nil {
		t.Fatalf("Load() error = %v", errLoad)
	}
	select {
	case <-notify:
	default:
		t.Fatal("empty reload did not notify load-limit waiters")
	}
}

// A request that waits for a load-limit slot captures its routing trace while
// the credential is full. The credential it finally uses must not be reported
// as blocked by the load limit.
func TestLoadLimitWaitedPickIsNotGated(t *testing.T) {
	exec := &mockCustomErrorExecutor{identifier: "claude"}
	a := newIssue7521Auth("load-waited-pick")
	a.Attributes[AttributeLoadLimit] = `{"max-concurrent":1}`
	m := newIssue7521Manager(t, nil, exec, a)
	lease, ok := m.acquireLoadLimit(a)
	if !ok {
		t.Fatal("acquire")
	}
	ctx, holder := routing.WithTraceHolder(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := m.Execute(ctx, []string{"claude"}, cliproxyexecutor.Request{Model: issue7521PoolModel}, cliproxyexecutor.Options{})
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("execute finished before the slot was released: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	lease.release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	trace := holder.Last()
	if trace == nil || trace.Pick < 0 || trace.Pick >= len(trace.Candidates) {
		t.Fatalf("trace = %+v", trace)
	}
	if gate := trace.Candidates[trace.Pick].Gate; gate != "" {
		t.Fatalf("picked candidate gate = %q, want none", gate)
	}
}
