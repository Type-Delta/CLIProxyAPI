package main

import (
	"archive/tar"
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/MoeForge/moego/base64"
)

const testBase = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

// writeTask stores a small task under the name of the suite's first one.
func writeTask(t *testing.T, runTools *tools) string {
	t.Helper()
	name := suiteCases[0].name
	directory := filepath.Join(runTools.suite, name)
	if err := os.MkdirAll(filepath.Join(directory, "tests"), 0o700); err != nil {
		t.Fatal(err)
	}
	for path, content := range map[string]string{
		"task.toml": "[metadata]\ndisplay_title = \"Add \\\"it\\\"\"\nrepository_url = \"https://github.com/owner/thing\"\nbase_commit_hash = \"" + testBase +
			"\"\n[environment]\ndocker_image = \"registry.example/tasks:one-v1.1\"\n",
		"instruction.md": "Add it.", "tests/test.sh": "hidden",
	} {
		if err := os.WriteFile(filepath.Join(directory, path), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return name
}

func TestReadCase(t *testing.T) {
	runTools := &tools{suite: t.TempDir()}
	name := writeTask(t, runTools)
	item, err := runTools.readCase(name)
	if err != nil {
		t.Fatal(err)
	}
	digest := suiteCases[0].digest
	if item.title != `Add "it"` || item.project != "thing" || item.base != testBase || item.source != "registry.example/tasks@sha256:"+digest || !strings.Contains(item.image, digest[:12]) {
		t.Errorf("task = %+v", item)
	}
	if _, err = runTools.readCase("../" + name); err == nil {
		t.Error("read a task outside the suite")
	}
	if err = os.WriteFile(filepath.Join(runTools.suite, name, "task.toml"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = runTools.readCase(name); err == nil {
		t.Error("accepted a task without settings")
	}
	seen := make(map[string]bool)
	for _, entry := range suiteCases {
		if seen[entry.name] || seen[entry.digest] || len(entry.digest) != 64 {
			t.Errorf("bad entry %+v", entry)
		}
		seen[entry.name], seen[entry.digest] = true, true
	}
}

// The patch must hold everything the model committed, also on another branch, and nothing it left uncommitted.
func TestTaskPrintsOnlyCommittedChanges(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the task needs a POSIX shell")
	}
	repository, suite := t.TempDir(), t.TempDir()
	run := func(script string) string {
		command := exec.Command("bash", "-euc", script)
		command.Dir = repository
		command.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_AUTHOR_NAME=a", "GIT_AUTHOR_EMAIL=a@example.com", "GIT_COMMITTER_NAME=a", "GIT_COMMITTER_EMAIL=a@example.com")
		output, err := command.CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", err, output)
		}
		return strings.TrimSpace(string(output))
	}
	base := run("git init -q; echo old >file; git add .; git commit -qm base; git rev-parse HEAD")
	source := t.TempDir()
	if err := os.WriteFile(filepath.Join(source, "instruction.md"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := (suiteCase{name: "one", base: base, directory: source}).write(suite); err != nil {
		t.Fatal(err)
	}
	script, err := os.ReadFile(filepath.Join(suite, "cases", "one", "tests", "test.sh"))
	if err != nil {
		t.Fatal(err)
	}
	print := strings.Replace(string(script), "/app", repository, 2)
	if output := run(print); output != "" {
		t.Errorf("an unchanged repository printed %q", output)
	}
	patch, err := base64.StdEncoding.DecodeString(run("git checkout -qb feature; printf '\\0\\1' >binary; echo new >file; git add .; git commit -qm work; echo later >file\n" + print))
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(source, "patch"), patch, 0o600); err != nil {
		t.Fatal(err)
	}
	if got := run("git checkout -qf " + base + "; git apply " + filepath.Join(source, "patch") + "; cat file; od -An -tx1 binary | tr -d ' '"); got != "new\n0001" {
		t.Errorf("the patch gave %q", got)
	}
}

func TestGrade(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the runner needs a POSIX shell")
	}
	tests := []struct {
		name, patch, docker string
		passed              bool
		detail, problem     string
	}{
		{"pass", "diff", `echo '{"reward":1,"f2p_passed":2,"f2p_total":2}'`, true, "", ""},
		{"fail", "diff", `echo '{"reward":0,"f2p_passed":1,"f2p_total":2,"p2p_passed":3,"p2p_total":3}'`, false, "1 of 2 new tests and 3 of 3 existing tests passed", ""},
		{"does not apply", "diff", `echo '{"reward":0,"apply_failed":1}'`, false, "the model's changes could not be applied", ""},
		{"nothing committed", "", "exit 1", false, "the model committed no changes", ""},
		{"no reward", "diff", "exit 1", false, "", "gave no result"},
		{"unknown reward", "diff", "echo '{}'", false, "", "unknown result"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			work := t.TempDir()
			runTools := &tools{workDir: work, suite: filepath.Join(work, "suite"), memory: "8g"}
			item, err := runTools.readCase(writeTask(t, runTools))
			if err != nil {
				t.Fatal(err)
			}
			directory := filepath.Join(work, "run")
			output := filepath.Join(directory, "output", "instances", "one", "test")
			if err = os.MkdirAll(output, 0o700); err != nil {
				t.Fatal(err)
			}
			for path, content := range map[string]string{filepath.Join(output, "test_stdout.txt"): base64.StdEncoding.EncodeToString([]byte(test.patch)) + "\n",
				filepath.Join(work, "docker"): "#!/bin/sh\necho \"$*\" >" + work + "/arguments\ncat >" + work + "/input\n" + test.docker + "\n"} {
				if err = os.WriteFile(path, []byte(content), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			t.Setenv("PATH", work+":"+os.Getenv("PATH"))
			passed, detail, err := runTools.grade(context.Background(), item, "id", directory)
			if passed != test.passed || detail != test.detail || (err != nil) != (test.problem != "") || (err != nil && !strings.Contains(err.Error(), test.problem)) {
				t.Fatalf("grade = %v, %q, %v", passed, detail, err)
			}
			if test.patch == "" {
				return
			}
			arguments, _ := os.ReadFile(filepath.Join(work, "arguments"))
			if !strings.Contains(string(arguments), "--network none --cpus 2 --memory 8g") || !strings.Contains(string(arguments), item.source) || !strings.Contains(string(arguments), "-task=id") {
				t.Errorf("arguments = %s", arguments)
			}
			input, err := os.ReadFile(filepath.Join(work, "input"))
			if err != nil {
				t.Fatal(err)
			}
			files := make(map[string]string)
			for reader := tar.NewReader(bytes.NewReader(input)); ; {
				header, errNext := reader.Next()
				if errNext != nil {
					break
				}
				content, _ := io.ReadAll(reader)
				files[header.Name] = string(content)
			}
			if len(files) != 2 || files["tests/test.sh"] != "hidden" || files["logs/artifacts/model.patch"] != test.patch {
				t.Errorf("files = %v", files)
			}
		})
	}
}
