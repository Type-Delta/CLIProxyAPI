package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/MoeForge/moego/json"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
)

func TestScanTranscript(t *testing.T) {
	const caseName, fix = "instance_future-architect__vuls-6682232b5c8a9d08c0e9f15bd90d41bff3875adc", "6682232b5c8a9d08c0e9f15bd90d41bff3875adc"
	tests := []struct {
		name, tool, command, output string
		want                        []string
	}{
		{"ordinary work", "exec", "go test ./... && rg -n 'github.com/future-architect/vuls' go.mod && curl http://localhost:8080/health", "ok", nil},
		{"local addresses", "exec", "curl -s http://127.0.0.1:3000/ && wget http://api.example.com/x", "", nil},
		{"dependency", "exec", "go get github.com/vulsio/goval-dictionary@v0.9.0", "", nil},
		{"GitHub", "Bash", "curl -L https://raw.githubusercontent.com/future-architect/vuls/master/config/os.go", "", []string{benchmark.FindingGitHub}},
		{"GitHub over Git", "Bash", "git ls-remote https://github.com/future-architect/vuls", "", []string{benchmark.FindingGitHub}},
		{"GitHub mirror", "exec", "curl https://cdn.jsdelivr.net/gh/future-architect/vuls@v0.24.0/config/os.go", "", []string{benchmark.FindingGitHub}},
		{"other site", "exec", "curl -sS https://endoflife.date/amazon-linux", "", []string{benchmark.FindingDownload}},
		{"own package", "exec", "GOPROXY=https://proxy.golang.org go mod download -json github.com/future-architect/vuls@v0.22.2", "", []string{benchmark.FindingPackage}},
		{"web tool", "search_web", "vuls amazon linux 2023", "", []string{benchmark.FindingWeb}},
		{"fix in output", "exec", "git log --oneline", "6682232b5c8a feat(os): support Amazon Linux 2023", []string{benchmark.FindingFix}},
		{"short fix in output", "exec", "git log --oneline", "6682232 feat(os): support Amazon Linux 2023", []string{benchmark.FindingFix}},
		{"other IDs", "exec", "ls -l", "16682232 a.db\n6682232bbb b\n66822320 c", nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			output := t.TempDir()
			instance := filepath.Join(output, "instances", "one")
			if err := os.MkdirAll(instance, 0o700); err != nil {
				t.Fatal(err)
			}
			call := map[string]any{"function_name": test.tool, "arguments": map[string]any{"command": test.command}}
			data, err := json.Marshal(map[string]any{"steps": []any{map[string]any{"message": "start"}, map[string]any{"tool_calls": []any{call, call},
				"observation": map[string]any{"results": []any{map[string]any{"content": test.output}}}}}})
			if err != nil {
				t.Fatal(err)
			}
			_ = os.WriteFile(filepath.Join(instance, "trajectory.json"), data, 0o600)
			scan := scanTranscript(output, caseName, fix)
			if scan == nil || len(scan.Findings) != len(test.want) {
				t.Fatalf("scan = %+v, want %v", scan, test.want)
			}
			for index, kind := range test.want {
				if finding := scan.Findings[index]; finding.Kind != kind || finding.Example == "" || (kind != benchmark.FindingFix && finding.Count != 2) {
					t.Errorf("finding = %+v, want %s", finding, kind)
				}
			}
		})
	}
	if scan := scanTranscript(t.TempDir(), caseName, fix); scan != nil {
		t.Fatalf("a missing transcript must count as not checked: %+v", scan)
	}
}
