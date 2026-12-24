package helps

import (
	"io"
	"strings"
	"testing"
)

type readAfterDoneBody struct {
	frames []string
	extra  chan struct{}
}

func (b *readAfterDoneBody) Read(p []byte) (int, error) {
	if len(b.frames) == 0 {
		close(b.extra)
		return 0, io.EOF
	}
	n := copy(p, b.frames[0])
	b.frames = b.frames[1:]
	return n, nil
}

func (*readAfterDoneBody) Close() error { return nil }

// A read racing Close after [DONE] never returns with Go 1.27's response
// draining, which would leave the client stream open.
func TestTrackGenerationBodyStopsReadingAtChatDone(t *testing.T) {
	source := &readAfterDoneBody{frames: []string{"data: {\"choices\":[]}\n\n", "data: [DONE]\n\n"}, extra: make(chan struct{})}
	body := (&UsageReporter{}).TrackGenerationBody(t.Context(), source, "chat")
	got, err := io.ReadAll(body)
	if err != nil || !strings.HasSuffix(string(got), "data: [DONE]\n\n") {
		t.Fatalf("body = %q, %v", got, err)
	}
	if err := body.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-source.extra:
		t.Fatal("source was read again after [DONE]")
	default:
	}
}
