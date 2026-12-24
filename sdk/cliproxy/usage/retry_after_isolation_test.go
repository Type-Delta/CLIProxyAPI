package usage

import (
	"context"
	"testing"
	"time"
)

type retryAfterMutator struct{ got chan Record }

func (o retryAfterMutator) HandleUsage(_ context.Context, r Record) {
	if r.Fail.RetryAfter != nil {
		*r.Fail.RetryAfter = 99
	}
	o.got <- r
}

func TestObserversDoNotShareRetryAfter(t *testing.T) {
	m := NewManager(8)
	o := retryAfterMutator{make(chan Record, 1)}
	if _, err := m.Register(o); err != nil {
		t.Fatal(err)
	}
	d := time.Second
	m.Publish(context.Background(), Record{Failed: true, Fail: Failure{StatusCode: 429, RetryAfter: &d}})
	<-o.got
	if d != time.Second {
		t.Fatalf("observer changed the caller's RetryAfter to %d", d)
	}
}
