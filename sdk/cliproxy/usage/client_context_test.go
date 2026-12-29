package usage

import (
	"context"
	"testing"
)

func TestCancellationCauseKeepsFirstInitiator(t *testing.T) {
	for _, internal := range []string{"none", "plain", "typed"} {
		t.Run(internal, func(t *testing.T) {
			client, closeClient := context.WithCancel(context.Background())
			defer closeClient()
			root := WithClientRequestContext(context.Background(), client)
			execution, cancel := context.WithCancelCause(root)
			defer cancel(ErrInternalCancellation)
			switch internal {
			case "plain":
				cancel(context.Canceled)
			case "typed":
				cancel(ErrInternalCancellation)
			}
			closeClient()
			<-root.Done()
			<-execution.Done()
			if got := ClientRequestCanceled(execution); got != (internal == "none") {
				t.Fatalf("client=%v cause=%v", got, context.Cause(execution))
			}
		})
	}
}

func TestClientContextAsExecutionParent(t *testing.T) {
	client, cancel := context.WithCancel(context.Background())
	defer cancel()
	execution := WithClientRequestContext(client, client)
	cancel()
	<-execution.Done()
	if !ClientRequestCanceled(execution) {
		t.Fatalf("cause=%v", context.Cause(execution))
	}
}

func TestCancelCausePrefersClientDisconnectWithoutAfterFuncRace(t *testing.T) {
	for i := 0; i < 1000; i++ {
		client, closeClient := context.WithCancel(context.Background())
		root := WithClientRequestContext(context.Background(), client)
		execution, cancel := context.WithCancelCause(root)
		// Immediately cancel execution right after closing client, racing with AfterFunc.
		closeClient()
		CancelCause(root, cancel)
		if !ClientRequestCanceled(execution) {
			t.Fatalf("iteration %d: client disconnect lost to internal cancel (cause=%v)", i, context.Cause(execution))
		}
	}

	// Internal cancellation before client disconnect must remain internal.
	client, closeClient := context.WithCancel(context.Background())
	root := WithClientRequestContext(context.Background(), client)
	execution, cancel := context.WithCancelCause(root)
	CancelCause(root, cancel)
	closeClient()
	if ClientRequestCanceled(execution) {
		t.Fatalf("internal cancel misattributed as client disconnect (cause=%v)", context.Cause(execution))
	}
}
