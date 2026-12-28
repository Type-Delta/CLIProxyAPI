CREATE TABLE IF NOT EXISTS {database}.benchmark_tries
(
    set_id String COMMENT 'Benchmark run ID',
    try_id String COMMENT 'Runner lease and benchmark Logs ID. Skipped tasks share a synthetic Logs ID by target and reason',
    target_id String COMMENT 'Configured model and effort target ID',
    model LowCardinality(String) COMMENT 'Model requested by the benchmark target',
    effort LowCardinality(String) COMMENT 'Reasoning effort requested by the target',
    harness LowCardinality(String) COMMENT 'CLI used to run the task',
    case_id String COMMENT 'Task name in the pinned suite',
    case_title String COMMENT 'Task title reported by the runner. Empty when the title was not recorded',
    repeat UInt32 COMMENT 'One-based task repetition',
    try UInt32 COMMENT 'One-based lease attempt within the repetition. A skipped task can have zero tries',
    result LowCardinality(String) COMMENT 'Pass, fail, invalid, skipped, running or stopped. A reported result can change when usage settles',
    reason LowCardinality(String) COMMENT 'Reason code for an invalid, stopped or skipped task, when available',
    detail String CODEC(ZSTD(3)) COMMENT 'Short runner explanation of the result',
    counted Bool COMMENT 'True for the final finished try of a task. Discarded tries and skipped tasks are false',
    suite_revision String COMMENT 'Pinned task suite and runner tool revision',
    run_trigger LowCardinality(String) COMMENT 'How the benchmark run started',
    run_state LowCardinality(String) COMMENT 'Latest state of the benchmark run',
    session_id String COMMENT 'Canonical CLI session ID in analytics. Join raw Antigravity requests through analytics_events',
    cli_version String COMMENT 'Installed CLI version reported by the runner',
    started_at Nullable(DateTime64(3, 'UTC')) COMMENT 'When CPA assigned the try. Null for skipped tasks',
    ended_at Nullable(DateTime64(3, 'UTC')) COMMENT 'When CPA received the result or closed the try, if known',
    agent_ms Int64 COMMENT 'CLI execution duration in milliseconds. Zero means unavailable',
    requests Nullable(Int64) COMMENT 'Proxy usage events matched to the CLI session',
    failed_requests Nullable(Int64) COMMENT 'Matched proxy usage events that failed',
    input_tokens Nullable(Int64) COMMENT 'Input tokens from matched usage events',
    cached_tokens Nullable(Int64) COMMENT 'Cached input tokens from matched usage events',
    output_tokens Nullable(Int64) COMMENT 'Output tokens from matched usage events',
    reasoning_tokens Nullable(Int64) COMMENT 'Reasoning tokens from matched usage events',
    total_tokens Nullable(Int64) COMMENT 'Total tokens from matched usage events',
    cost_nano_usd Nullable(Int64) COMMENT 'Known cost in billionths of one US dollar. Null when pricing or usage is missing',
    avg_cpu_percent Nullable(Float64) COMMENT 'Mean container CPU percent. One full processor is 100',
    peak_cpu_percent Nullable(Float64) COMMENT 'Highest sampled container CPU percent. One full processor is 100',
    avg_memory_mb Nullable(Int64) COMMENT 'Mean sampled container memory in MB',
    peak_memory_mb Nullable(Int64) COMMENT 'Peak container memory in MB',
    resource_sample_count UInt32 COMMENT 'Samples used for resource averages',
    scan_checked Bool COMMENT 'True if the runner checked the transcript for suspicious tool use',
    scan_kinds Array(String) COMMENT 'Kinds of scan findings, parallel to scan_counts and scan_examples',
    scan_counts Array(UInt32) COMMENT 'Number of matches for each scan kind',
    scan_examples Array(String) CODEC(ZSTD(3)) COMMENT 'First redacted example for each scan kind'
)
ENGINE = ReplacingMergeTree
ORDER BY (set_id, try_id, case_id, repeat)
COMMENT 'Benchmark task tries and skipped tasks. Read FINAL for the latest result, usage and run state';

CREATE TABLE IF NOT EXISTS {database}.benchmark_steps
(
    set_id String COMMENT 'Benchmark run ID',
    try_id String COMMENT 'Runner lease. Join benchmark_tries for model, task and CLI session',
    step UInt32 COMMENT 'One-based position in the runner trajectory',
    call UInt32 COMMENT 'One-based tool call position within the step, or zero if it had no calls',
    at Nullable(DateTime64(3, 'UTC')) COMMENT 'Timestamp reported in the trajectory, if present and parseable',
    source LowCardinality(String) COMMENT 'Step author or source in the runner trajectory',
    message String CODEC(ZSTD(3)) COMMENT 'Redacted step message, stored on the first row of the step',
    reasoning String CODEC(ZSTD(3)) COMMENT 'Redacted reasoning, stored on the first row of the step',
    tool_name LowCardinality(String) COMMENT 'Tool or function invoked by this call',
    tool_call_id String COMMENT 'Trajectory tool call ID used to match observations',
    arguments String CODEC(ZSTD(3)) COMMENT 'Redacted tool input as text or JSON',
    output String CODEC(ZSTD(3)) COMMENT 'Redacted observations matched by source call ID, in trajectory order',
    upload_id FixedString(32) COMMENT 'Internal digest of the runner payload that supplied this row'
)
ENGINE = ReplacingMergeTree
ORDER BY (set_id, try_id, step, call)
COMMENT 'Normalized CLI trajectory rows. Read FINAL and order by step and call';

CREATE TABLE IF NOT EXISTS {database}.benchmark_files
(
    set_id String COMMENT 'Benchmark run ID',
    try_id String COMMENT 'Runner lease. Join benchmark_tries for model, task and CLI session',
    name LowCardinality(String) COMMENT 'Artifact filename, with output results distinguished from instance result',
    content String CODEC(ZSTD(3)) COMMENT 'Redacted file text. Large files retain the head and tail with a truncation marker',
    bytes UInt64 COMMENT 'Original file size before truncation and redaction',
    truncated Bool COMMENT 'True if the runner omitted the middle of this file',
    upload_id FixedString(32) COMMENT 'Internal digest of the runner payload that supplied this row'
)
ENGINE = ReplacingMergeTree
ORDER BY (set_id, try_id, name)
COMMENT 'Redacted benchmark artifacts, including grading output, patches and CLI logs. Read FINAL';

CREATE TABLE IF NOT EXISTS {database}.benchmark_samples
(
    set_id String COMMENT 'Benchmark run ID',
    try_id String COMMENT 'Runner lease. Join benchmark_tries for model, task and CLI session',
    at DateTime64(9, 'UTC') COMMENT 'When CPA accepted the runner resource sample',
    phase LowCardinality(String) COMMENT 'Task phase reported by the runner',
    cpu_percent Float64 COMMENT 'Container CPU use. One full processor is 100',
    memory_mb Int64 COMMENT 'Container memory in MB at sampling time',
    peak_memory_mb Int64 COMMENT 'Peak container memory in MB since the previous sample',
    host_cpu_percent Float64 COMMENT 'CPU use of the runner machine, from zero to 100 percent',
    host_memory_available_mb Int64 COMMENT 'Available memory in MB on the runner machine'
)
ENGINE = ReplacingMergeTree
ORDER BY (set_id, try_id, at)
COMMENT 'Per-try resource samples from benchmark runner polls, including passing tries. Read FINAL';
