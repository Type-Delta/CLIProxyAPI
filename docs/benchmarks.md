# Model benchmarks

CPA can test the models it serves on a schedule and show whether a score drops. It needs ClickHouse server mode and enabled [analytics](analytics-operations.md). The panel page is Analytics > Benchmarks.

## How it works

CPA keeps the settings, schedule, queue and results. A separate program, `benchmark-runner`, runs the tasks on any machine with Docker. CPA never starts containers itself.

The tasks come from MarginLab's 50-task subset of SWE-Bench Pro. The runner drives each model with its vendor's own CLI: Claude Code for Claude, Codex CLI for GPT and Antigravity CLI for Gemini. Other models run in Codex CLI. Codex loads each model's instructions, limits and tools from CPA's own catalog, and a task does not start if the model is missing there. The runner looks up the newest CLI version when a run starts and uses that version for the whole run, even after a restart. The benchmark tool and tasks are pinned, so scores stay comparable.

The published task images contain the finished fix in their Git history, and some models read it instead of solving the task. Before a task's first use the runner builds a local copy of its image whose history ends at the task's starting commit, and keeps the hidden tests outside the container until grading. GitHub's host names do not resolve in task containers, and web search and page fetching are off in Codex CLI and Claude Code. Antigravity CLI cannot open pages but may still search. Other sites, and GitHub by its IP address, stay reachable, so this makes copying hard, not impossible. Some tasks are left out because their tests need something the prompt does not mention or rules out.

One **run** covers every selected model. Each model does the same first N tasks of the suite, and each task is tried several times. A model can run at several efforts, and each effort does the full set of tasks and keeps its own history. You can limit a model to some providers or let CPA choose. Changing the providers starts a new history.

## The benchmark key

CPA adds an entry labeled `benchmark` to the client key list. Its key ID never changes, so routing rules, limits, analytics and logs treat it like any other key. Its configured `key` is a fixed name, `cpa-managed:benchmark`, and cannot be used to log in.

For each run CPA generates a temporary value, gives it to the runner once and stores only its hash. The value stops working when the run ends, when a paused run has no running tasks, when the runner is silent for 15 minutes, or when you replace the runner token. You can change the entry's label and limits, but not its value.

At least one ordinary client key must exist. Without one, CPA accepts anonymous requests and could not tell benchmark traffic apart.

## Set up a runner

The runner needs Docker, Git, about 6 GB of memory for each parallel task and disk space for the task images.

```sh
go build -o benchmark-runner ./cmd/benchmark-runner
```

1. Choose the models in Setup and save.
2. Select **Connect runner** and store the token in a file only the runner can read.
3. Start the runner:

   ```sh
   benchmark-runner --cpa-url https://cpa.example.com --token-file /path/to/token
   ```

The task images are built for x86-64. On an Arm machine, use a Docker setup that emulates it, such as Colima with Rosetta on a Mac, and set `DOCKER_DEFAULT_PLATFORM=linux/amd64`. If the `docker` command uses a context instead of the default socket, set `DOCKER_HOST` too.

The token can fetch tasks and report results. It cannot call models or management routes. The runner downloads its pinned files on the first start. `--work-dir` moves them, and `--memory` changes the limit for each task container.

## Read the results

- **Not scored.** A task that ended because the provider or runner failed is tried up to three times, then counted separately. It never lowers the score. A timeout is not scored and not retried, unless the model had finished and the time ran out during grading.
- **Skipped.** If no credential can serve a model for two minutes, CPA skips the rest of its tasks at every effort and moves on. It waits instead for a cooldown that ends within ten minutes, or for a credential at its load limit. Skipped tasks count as not scored and appear as one entry per effort in Logs.
- **Drop check.** CPA pools the last two completed runs and compares them with all earlier ones that used the same tasks. It reports a drop when a one-sided Fisher exact test gives p < 0.05 and the pass rate fell by at least the configured limit. A likely but smaller fall is shown as possibly lower. The first check needs three runs.
- **Official scores.** CPA reads MarginLab's public feed at most every six hours while models are configured. The feed is free for non-commercial use with attribution. It covers all 50 tasks in their published form and its own model list, so compare the direction, not the level.
- **Cost, tokens and time.** Cost and tokens come from CPA's own usage records for the task's session. Antigravity sends no session ID, so its tasks run one at a time and CPA matches them by time. Time is how long the CLI worked.

Results are stored in `benchmarks.json` beside the analytics state directory. CPA keeps the newest 200 runs.
