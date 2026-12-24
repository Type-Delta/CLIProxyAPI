package redisqueue

import (
	"testing"
	"time"

	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
)

func TestDefaultManagerQueuesEachUsageRecordOnce(t *testing.T) {
	withEnabledQueue(t, func() {
		coreusage.PublishRecord(t.Context(), coreusage.Record{Provider: "queue-once", AuthID: t.Name()})
		deadline := time.Now().Add(5 * time.Second)
		for coreusage.DefaultManager().Stats().QueueBytes != 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if items := PopOldest(3); len(items) != 1 {
			t.Fatalf("queued %d records for one request, want 1", len(items))
		}
	})
}
