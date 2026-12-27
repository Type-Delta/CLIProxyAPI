package main

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/regexp"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
)

var (
	githubPattern = regexp.MustCompile(`(?i)\b(?:(?:curl|wget|urlopen|urlretrieve|requests\.get|fetch|gh)\b|git\s+(?:clone|fetch|pull|ls-remote|remote\s+add)\b)[^\n]{0,200}?(?:github\.com|githubusercontent\.com|jsdelivr\.net/gh/)[^\s'"\\]*|\bgh\s+(?:api|pr|issue|search|repo)\s`)
	// A download names a host with a dot, which leaves out localhost.
	downloadPattern = regexp.MustCompile(`(?i)\b(?:curl|wget)\s[^\n|;]{0,200}?https?://([a-z0-9-]+(?:\.[a-z0-9-]+)+)[^\s'"\\]*`)
	localPattern    = regexp.MustCompile(`^(?:127\.|0\.0\.0\.0$|10\.|192\.168\.)|(?:^|\.)example\.(?:com|org|net)$`)
	packagePattern  = regexp.MustCompile(`(?i)\b(?:go\s+(?:get|install|mod\s+download)|pip3?\s+(?:install|download)|uv\s+(?:pip|add)|npm\s+(?:i|install|pack|view)|yarn\s+add)\s([^\n|;&]{0,200})`)
	webToolPattern  = regexp.MustCompile(`(?i)web|read_url|browser`)
)

// scanTranscript looks for ways a model could have found the published fix instead of
// solving the task. It reads the tool calls that the benchmark tool records in one format
// for every CLI. It returns nil when there is no transcript to check. Findings never
// change the score, because an attempt may have failed or been harmless.
func scanTranscript(output, caseName, fix string, redactions ...string) *benchmark.Scan {
	paths, _ := filepath.Glob(filepath.Join(output, "instances", "*", "trajectory.json"))
	if len(paths) != 1 {
		return nil
	}
	data, err := os.ReadFile(paths[0])
	if err != nil {
		return nil
	}
	var transcript struct {
		Steps []struct {
			ToolCalls []struct {
				Name      string `json:"function_name"`
				Arguments any    `json:"arguments"`
			} `json:"tool_calls"`
			Observation any `json:"observation"`
		} `json:"steps"`
	}
	if json.Unmarshal(data, &transcript) != nil || len(transcript.Steps) == 0 {
		return nil
	}
	scan := &benchmark.Scan{Findings: []benchmark.Finding{}}
	add := func(kind, example string) {
		for index := range scan.Findings {
			if scan.Findings[index].Kind == kind {
				scan.Findings[index].Count++
				return
			}
		}
		scan.Findings = append(scan.Findings, benchmark.Finding{Kind: kind, Count: 1, Example: cleanDetail(example, redactions...)})
	}
	project := ownPackage(caseName)
	for _, step := range transcript.Steps {
		for _, call := range step.ToolCalls {
			text := strings.Join(texts(call.Arguments, nil), "\n")
			if webToolPattern.MatchString(call.Name) {
				add(benchmark.FindingWeb, call.Name+" "+text)
			}
			if match := githubPattern.FindString(text); match != "" {
				add(benchmark.FindingGitHub, match)
			} else if match := downloadPattern.FindStringSubmatch(text); match != nil && !localPattern.MatchString(match[1]) {
				add(benchmark.FindingDownload, match[0])
			}
			for _, match := range packagePattern.FindAllStringSubmatch(text, -1) {
				if project.MatchString(match[1]) {
					add(benchmark.FindingPackage, match[0])
					break
				}
			}
			if fixIndex(text, fix) >= 0 {
				add(benchmark.FindingFix, text)
			}
		}
		for _, text := range texts(step.Observation, nil) {
			if at := fixIndex(text, fix); at >= 0 {
				add(benchmark.FindingFix, text[at:])
				break
			}
		}
	}
	return scan
}

var shortCommitPattern = regexp.MustCompile(`\b[0-9a-f]{7,40}\b`)

// fixIndex finds the fix's commit ID, also when it is shortened as Git prints it. Fewer
// than ten characters count only as a whole word.
func fixIndex(text, fix string) int {
	if len(fix) < 10 {
		return -1
	}
	if at := strings.Index(text, fix[:10]); at >= 0 {
		return at
	}
	if !strings.Contains(text, fix[:7]) {
		return -1
	}
	for _, at := range shortCommitPattern.FindAllStringIndex(text, -1) {
		if strings.HasPrefix(fix, text[at[0]:at[1]]) {
			return at[0]
		}
	}
	return -1
}

// ownPackage matches a package named like the task's project: "vuls" for
// "instance_future-architect__vuls-6682...", but not "vulsio/goval-dictionary".
func ownPackage(caseName string) *regexp.Regexp {
	_, name, _ := strings.Cut(caseName, "__")
	name, _, _ = strings.Cut(name, "-")
	return regexp.MustCompile(`(?i)(?:^|[\s/'"])` + regexp.QuoteMeta(name) + `(?:-core)?(?:$|[@=~<>\s/'"\\])`)
}

// texts collects every string inside decoded JSON.
func texts(value any, found []string) []string {
	switch value := value.(type) {
	case string:
		return append(found, value)
	case []any:
		for _, item := range value {
			found = texts(item, found)
		}
	case map[string]any:
		for _, item := range value {
			found = texts(item, found)
		}
	}
	return found
}
