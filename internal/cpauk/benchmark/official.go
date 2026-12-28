package benchmark

import "strings"

// OfficialScore is a published result for one model at one effort.
type OfficialScore struct {
	PassRate float64 `json:"pass_rate"`
	// Tasks is how many tasks the score covers.
	Tasks int `json:"tasks"`
	// SameTasks reports that the score covers exactly the tasks the runner uses.
	SameTasks bool   `json:"same_tasks"`
	Source    string `json:"source"`
	URL       string `json:"url"`
	// Date is the day the score was measured, or published if the source does not say.
	Date string `json:"date"`
}

// officialSuite is the suite the scores below belong to, as runners name it.
const officialSuite = "deep-swe-v1.1@"

const (
	officialPaper    = "Beirami et al., Table 30"
	officialPaperURL = "https://arxiv.org/abs/2612.39507"
	officialPaperDay = "2026-12-23"
)

// officialScores are published DeepSWE v1.1 results by model and effort. The paper ran every
// model in its vendor's own CLI, as the runner does. The board used mini-swe-agent, but it
// publishes every attempt, so its score is for the runner's own 20 tasks: 55 of 80 passed.
var officialScores = map[string]OfficialScore{
	"gpt-5.6-sol@high":   {PassRate: 0.6875, Tasks: 20, SameTasks: true, Source: "DeepSWE leaderboard", URL: "https://deepswe.datacurve.ai", Date: "2026-07-06"},
	"gpt-6.2-sol@high":   {PassRate: 0.694, Tasks: 113, Source: officialPaper, URL: officialPaperURL, Date: officialPaperDay},
	"gpt-6.2-astra@high": {PassRate: 0.721, Tasks: 113, Source: officialPaper, URL: officialPaperURL, Date: officialPaperDay},
	"gemini-4-neon@high": {PassRate: 0.712, Tasks: 113, Source: officialPaper, URL: officialPaperURL, Date: officialPaperDay},
}

// officialScore returns the published score to compare a target with, if the newest run
// tested that target with the same suite.
func officialScore(target Target, newest *Set) *OfficialScore {
	score, found := officialScores[target.Model+"@"+target.Effort]
	if !found || newest.target(target.ID).ID == "" || !strings.HasPrefix(newest.SuiteRevision, officialSuite) {
		return nil
	}
	return &score
}
