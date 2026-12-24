package executor

import (
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
	_ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestKiroChatLateInstructionsStaySystemContent(t *testing.T) {
	body := []byte(`{"model":"claude-opus-4.6","messages":[{"role":"system","content":"BASE"},{"role":"user","content":"first"},{"role":"assistant","content":"answer"},{"role":"user","content":"second"},{"role":"developer","content":"LATE"},{"role":"user","content":"third"}]}`)
	payload := kiroRequestPayload(cliproxyexecutor.Request{Model: "claude-opus-4.6", Payload: body}, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAI})
	if system := ojson.GetBytes(payload, "system").Raw; !strings.Contains(system, "BASE") || !strings.Contains(system, "LATE") {
		t.Fatalf("system = %s, want BASE and LATE", system)
	}
	wire, err := buildKiroPayload("claude-opus-4.6", payload, "", "conversation")
	if err != nil {
		t.Fatal(err)
	}
	current := ojson.GetBytes(wire, "conversationState.currentMessage.userInputMessage.content").String()
	if strings.Contains(current, "LATE") || !strings.Contains(current, "third") {
		t.Fatalf("current user message = %q", current)
	}
}
