# Model benchmarks

CPA can test the models it serves on a schedule and show whether a score drops. It needs ClickHouse server mode and enabled [analytics](analytics-operations.md). The panel page is Analytics > Benchmarks.

## How it works

CPA keeps the settings, schedule, queue and results. A separate program, `benchmark-runner`, runs the tasks on any machine with Docker. CPA never starts containers itself.

The tasks are 20 of the 113 in [DeepSWE v1.1](https://github.com/datacurve-ai/deep-swe). Each asks for a new feature in an open-source project and checks its behaviour with hidden tests. Tasks with known grading faults were left out, and the rest were chosen so that their combined score stays close to the full suite's. The runner drives each model with its vendor's own CLI: Claude Code for Claude, Codex CLI for GPT and Antigravity CLI for Gemini. Other models run in Codex CLI. Codex loads each model's instructions, limits and tools from CPA's own catalog, and a task does not start if the model is missing there. The runner looks up the newest CLI version when a run starts and uses that version for the whole run, even after a restart. The benchmark tool and tasks are pinned, so scores stay comparable.

The model works in a container that never holds the hidden tests. When it finishes, the runner takes the changes it committed, applies them to a fresh copy of the task without a network and runs the suite's own grader there. Work the model did not commit does not count; every prompt asks for a commit. A task container can look up only CPA and the servers its CLI is installed from, and a proxy checks the address and host name of each connection, so GitHub, its mirrors and package registries such as PyPI are out of reach by name and by IP address. The install servers include npm, where a newer release of the task's own project could contain the solution, so they close when the CLI makes its first connection to CPA, before the model can run a command. After that only CPA is reachable. Web search and page fetching are off: Codex CLI and Claude Code by their own settings, while Antigravity CLI cannot open pages and CPA refuses its searches, because it has no setting for them. CPA refuses declared search and page tools in requests made with the benchmark key, and the key works only on the endpoints these CLIs use. This covers what the CLIs send, not every request a model could write by hand with its key. A model may also remember a public fix from training, so this makes copying hard, not impossible. Some tasks are left out because their tests need something the prompt does not mention or rules out.

One **run** covers every selected model. Each model does every task in the runner's list, and **tries per task** sets how often. The number of tasks is not a setting, because each task has to be checked before it can be trusted; [Change the tasks](#change-the-tasks) explains how. A model can run at several efforts, and each effort does the full set of tasks and keeps its own history. You can limit a model to some providers or let CPA choose. Changing the providers starts a new history.

## What runs when

**Parallel tasks** is a limit, not a target. Providers share the slots evenly: the next task goes to the provider with the fewest running tasks, and within one provider the model list decides.

The runner reports the CPU and memory of its machine, of the Docker virtual machine if there is one, and of each task. CPA starts one task, measures it for at least a minute, and starts another only when all of this holds:

- The CPU averaged at most 60% over the last 10 minutes and since the newest task began working.
- The free memory covers the highest use seen for that task plus **memory headroom per task** (2 GB by default), after leaving running tasks room to grow. Before anything was measured, 4 GB must be free.

If measuring fails, one task runs at a time. A runner too old to report resources only has the limit.

When a model's quota runs out, CPA postpones it, runs the others and returns to it when quota is back. A try that ended this way does not use up one of its three tries, up to ten times per task. When nothing can run at all, the run waits up to three hours for quota or for the machine to calm down, then skips what is left. A model whose quota returns later than that is skipped once the others are done.

A restart of CPA does not end a run. The runner finishes its tasks and delivers the results later, and a task that timed out during the restart is repeated. A restart of the runner loses its running tasks, which start over.

## The benchmark key

CPA adds an entry labeled `benchmark` to the client key list. Its key ID never changes, so routing rules, limits, analytics and logs treat it like any other key. Its configured `key` is a fixed name, `cpa-managed:benchmark`, and cannot be used to log in.

For each run CPA generates a temporary value, gives it to the runner once and stores only its hash. The value stops working when the run ends, when a paused run has no running tasks, when a run waits without running tasks, when the runner is silent for 15 minutes, or when you replace the runner token. Replacing the token stops running tasks; they start over once the runner has the new one. You can change the entry's label and limits, but not its value.

At least one ordinary client key must exist. Without one, CPA accepts anonymous requests and could not tell benchmark traffic apart.

## Set up a runner

The runner needs Docker with at least 2 CPUs, Git, at least 4 GB of free memory for the first task and disk space for the task images.

Download `benchmark-runner_<os>_<arch>` from the newest `benchmark-runner-*` release of this repository, name it `benchmark-runner` and make it executable. You can also build it with `go build -o benchmark-runner ./cmd/benchmark-runner`, but such a build never updates itself.

1. Choose the models in Setup and save.
2. Select **Connect runner** and store the token in a file only the runner can read.
3. Start the runner:

   ```sh
   benchmark-runner --cpa-url https://cpa.example.com --token-file /path/to/token
   ```

The task images are built for x86-64. On an Arm machine, use a Docker setup that emulates it, such as Colima with Rosetta on a Mac, and set `DOCKER_DEFAULT_PLATFORM=linux/amd64`. If the `docker` command uses a context instead of the default socket, set `DOCKER_HOST` too.

The token can fetch tasks and report results. It cannot call models or management routes. The runner downloads its pinned files on the first start. `--work-dir` moves them, and `--memory` changes the memory limit for each task container, 8 GB by default. Each one also gets 2 CPUs. DeepSWE uses the same limits.

### Updates

A CPA image from CI knows which runner release it was built with. When a connected runner has another version, it downloads that release while its tasks go on, compares it with the checksum in the image and starts it once as a test. CPA orders the switch only when no run is active, and runs that come due meanwhile wait. A runner only accepts releases from the repository it was built in.

A new version is on trial until CPA answers it. If it stops, or gets no answer for five minutes, the runner returns to the version before it, which stays beside the program as `benchmark-runner.previous`. Setup shows the reason and a **Try again** button; CPA does not repeat a failed update by itself. If the runner does not come back within ten minutes, Setup says so and runs may start again.

The runner replaces its own file, so it needs write access to the directory it is in. The switch keeps the process ID and options, and a service manager does not notice it.

## Read the results

- **Not scored.** A task that ended because the provider or runner failed is tried up to three times, then counted separately. It never lowers the score. When quota runs out, the task does not use up a try: CPA pauses that model and repeats the task later while other models go on. When the provider is overloaded, CPA and the CLIs keep retrying inside the task. If the task still ends, CPA repeats it as soon as no untried task is waiting for the slot, without using up a try, for 30 repeats or six hours, whichever is longer. A task may take four hours, which only stops one that is stuck. It is then not scored and not retried, unless its last request failed at the provider. Hidden tests that take over 30 minutes are stopped and the task is repeated.
- **Skipped.** CPA skips a model's remaining tasks when nothing else can run and it has had no usable credential for two minutes, its quota does not return in time, or the machine stays too busy. Skipped tasks count as not scored and appear as one entry per effort in Logs.
- **Benching.** Results appear as soon as a task finishes. A model shows Benching until all its tasks in the running run are done, then its drop check applies without waiting for the other models.
- **Flagged.** After each task the runner searches the model's tool calls for signs that it looked for a published solution: GitHub or a mirror, the project's own package, another website or a web tool. Logs marks such a try and shows the first match of each kind. Most are attempts that failed because the server is out of reach. A flag never changes the score. Tries without a readable transcript are listed as not checked.
- **Drop check.** CPA pools the last two runs and compares them with all earlier ones that used the same tasks. It reports a drop when a one-sided Fisher exact test gives p < 0.05 and the pass rate fell by at least the configured limit. A likely but smaller fall is shown as possibly lower. The first check needs three runs.
- **Time left.** CPA plays the rest of the run forward with the speed of the same model and effort in this run, then in earlier runs, then of other models. It is unknown until the first task finishes.
- **Earlier setups.** Results stay in the charts when the tasks or the way they are run change. A dotted line marks each change, and no score line crosses it, because the scores on either side are not comparable. The drop check, the usage comparison and the first and latest scores use only the newest setup. A model without a result in it shows its last score with the label Earlier tasks.
- **Official scores.** Published DeepSWE v1.1 scores for the same model and effort, stored in CPA with their source and date. Their lines span the whole chart, because most were published before the first run. A score from the official board covers the runner's own 20 tasks. The others cover all 113, so a few points of difference mean nothing. With 20 tasks tried once, chance alone moves a score by about 14 points either way.
- **Cost, tokens and time.** Cost and tokens come from CPA's own usage records for the task's session. Antigravity sends no session ID, so the runner adds the task to its key (`<key>.<task>`) and CPA uses that as the session. Time is how long the CLI worked.

Results are stored in `benchmarks.json` beside the analytics state directory. CPA keeps the newest 200 runs. For tasks that failed, were not scored or were skipped, it also keeps resource samples and events in `benchmark-telemetry` for the newest 20 runs. Every measured task keeps its average and highest use.

With ClickHouse configured, CPA also archives all tries and skipped tasks in `benchmark_tries` and measurements in `benchmark_samples`. The runner uploads the transcript to `benchmark_steps` and bounded files such as `grading.log` and `model.patch` to `benchmark_files`. Each file keeps up to 1 MiB, or 256 KiB for the CLI terminal log. If it is longer, the runner keeps the start and end. These tables have no automatic expiry. [Agent SQL](../internal/agentdocs/sql.md#benchmark-runs) shows how to look up a task by its run ID and lease.

On startup CPA backfills try rows from its retained run history. Resource samples accumulate from polls after the upgrade. The runner tries to upload logs from the local task folders it still has, up to its usual 50-folder retention. During a prolonged outage a folder can age out before it reaches CPA.

## Change the tasks

This part is for people and agents who change the benchmark itself. The parts live in these places:

| What | Where |
| --- | --- |
| Models, efforts, providers, schedule, tries, limits | Setup page, or `PUT /v8/management/analytics/benchmarks/settings` |
| Task list and image digests | `suiteCases` in `cmd/benchmark-runner/suite.go` |
| Suite repository and commit | `suiteName`, `suiteRepo` and `suiteCommit` in the same file |
| CPU limit, servers a task can reach, grading | `taskCPUs` in `tools.go`, `installHosts` and `grade` in `suite.go` |
| Memory limit | `--memory` of the runner |
| Published scores | `internal/cpauk/benchmark/official.go` |
| Suite names in the charts | `SUITE_NAMES` in the panel's `benchmarkModel.ts` |

The runner sends its task list and **suite revision** to CPA. A run always uses the whole list, so no setting has to change with it. The revision joins the suite commit, the versions of the benchmark tool and `sealVersion`. Runs with another revision or number of tasks form a new setup.

### Pick a task

1. Leave out tasks with known faults. Check the suite's issue tracker and published reviews for hidden tests that reject valid solutions or need something the prompt does not say.
2. Prefer tasks that some strong attempts pass and others fail. A task that everyone passes, or nobody passes, tells you nothing about a drop. The official board publishes every attempt.
3. Compare the whole list with the full suite: over the models on the board, the average score on your tasks should stay close to the score on all tasks.
4. Mix repositories and languages, and check that the image and its tests fit in the CPU and memory limits.

### Check it before it ships

Do this on the machine that runs the benchmark, or one with the same architecture. Emulated x86-64 can break tests that pass elsewhere.

1. Pin the image by digest. Read it with `docker buildx imagetools inspect <image>:<tag>`; the tag is `docker_image` in the task's `task.toml`.
2. Grade the untouched task. It must fail. A pass means the tests do not check the feature.
3. Grade the suite's reference solution. It must pass, with the same CPU and memory limits as a real run. Repeat it a few times if the tests depend on time or parallel work.

   With a checkout of the suite, both checks are one command each. Run it in the task's folder, first with an empty file as the patch and then with `solution/solution.patch`:

   ```sh
   docker run --rm --network none --cpus 2 --memory 8g --entrypoint bash \
     -v "$PWD/tests:/tests:ro" -v "/path/to/patch:/logs/artifacts/model.patch:ro" <image>@sha256:<digest> \
     -c 'mkdir -p /logs/verifier; bash /tests/test.sh >&2 </dev/null; cat /logs/verifier/reward.json'
   ```

   `"reward": 1` is a pass. The other numbers count the new (`f2p`) and existing (`p2p`) tests that passed.
4. Run one real try for each CLI you use, so that installing and starting it in this image is tested too. Alpine images need extra care.
5. After the first full run, open **Results by task** and switch it to **Models**. If every model fails a task, read `grading.log` in the runner's work folder and compare the pass rate on the official board before you keep it.

### Ship it

1. Edit `suiteCases`. Raise `sealVersion` if the change can move scores but the suite commit stays the same, for example when you swap a task and keep the count, or change limits, network rules or grading. Without that, CPA compares the new scores with the old ones.
2. For another suite, also change its name, repository and commit, adapt `readCase` and `grade` to its files, and replace the published scores. Scores belong to one suite; `officialSuite` hides them for any other.
3. For a published score, store the source, the link, the date and how many tasks it covers. Set `SameTasks` only if it was computed from exactly the runner's tasks, and recompute it when the list changes.
4. Run `go test ./cmd/benchmark-runner ./internal/cpauk/benchmark`, update this file and `FORK.md`, and let CI publish the runner. A connected runner updates itself between runs.
5. Start a run by hand and watch it. The drop check starts again and needs three runs.
