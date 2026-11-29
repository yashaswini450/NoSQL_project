# Four-member project plan

Build one tool with Pig, MongoDB, MapReduce and Hive backends, a shared controller,
PostgreSQL storage and a separate SQL reporter. This replaces the Phase-1 division.

## Ownership

| Member | Main work | Supporting work |
|---|---|---|
| 1 — Shrey | Pig | Controller, batching and canonical parsing rules |
| 2 — Abhinav | MongoDB | Final integration, four-engine verification and experiments |
| 3 — Vishal | MapReduce and Hive | Native runtime setup, tests and implementation explanations for both |
| 4 — Yashaswini | PostgreSQL storage and reporting | Migrations, report assembly and live-demo coordination |

Each owner installs, tests and fixes their own component and supplies their report
section and demonstration. Abhinav coordinates comparison; backend owners fix failures.
Vishal's implementation and handoff do not depend on Pig being ready.

## Shared interface

Every engine implements `setup(run_id)`, `process_batch(batch_id, raw_lines)`,
`finalize()` and `teardown()` through `BaseETLPipeline`.

- Setup checks dependencies and allocates isolated resources before raw input is read.
- Process each nonempty raw batch inside the selected technology and return its integer
  malformed count. Preserve all valid batches for final global aggregation.
- Finalize returns `{"q1": [...], "q2": [...], "q3": [...]}` using `RESULT_COLUMNS`.
- Teardown closes resources and never removes another run's data.
- The common loader validates results and writes PostgreSQL; the reporter reads SQL
  after ETL finishes. No backend introduces a separate controller or reporting schema.

Use only the official decompressed July and August NASA files, in that order, for
submission experiments. Do not replace raw input with externally cleaned CSV or JSON.
The current parser version defines the shared nine-field parsing contract. Preserve
server-local dates/hours and resource names, use zero for missing/`-` bytes and null
for missing protocol. Count malformed records in batching, but exclude them from queries.

| Query | Calculation | Output |
|---|---|---|
| Q1 | Group date/status, count requests, sum bytes | log_date, status_code, request_count, total_bytes |
| Q2 | Global top 20 resources, bytes, exact distinct hosts | resource_path, request_count, total_bytes, distinct_host_count |
| Q3 | Group date/hour, count errors 400–599 and all requests, rate, exact error hosts | log_date, log_hour, error_request_count, total_request_count, error_rate, distinct_error_hosts |

Q2 ties use resource path ascending. Never sum batch-level distinct counts or discard
resources through batch-level top-20 filtering. Q3 retains zero-error hours and uses
unrounded intermediate rates. Batch IDs start at 1, continue across files and include
the final partial batch. Average batch size is total input records / nonempty batches.
Final SQL results use batch K with explicit coverage 1..K.

The timer starts before reading raw input and ends after the aggregate SQL commit.
Installation, downloading and separately rendering reports are excluded.

## Work packages

### Shrey

Preserve the CLI, batcher and parsing specification. Implement `PigPipeline` with native
Pig parsing and separate Q1–Q3 stages. Parsing UDFs execute inside Pig. Grouping,
distinct counting and global ranking remain native. Deliver scripts/UDF source,
runtime configuration, regression tests and an end-to-end PostgreSQL run.

### Abhinav

Maintain native MongoDB parsing and aggregation and its regression tests. Extend the
existing equivalence runner to all four available backends. Verify source hashes,
parser versions, batch accounting and every result column. Coordinate final measured
experiments and give each backend owner reproducible failure cases and run IDs.
Supply MongoDB and experimental-comparison sections for the report.

### Vishal

Preserve the tested Hadoop MapReduce backend and its separate parsing/Q1/Q2/Q3 tasks.
Implement `HivePipeline` using the same controller and loader. Use an isolated Hive
4.0.1/Java 8 runtime with HiveServer2 and Beeline; keep MapReduce's Java configuration
unchanged. Validate startup before timed work.

Load unchanged raw batches into run-specific Hive staging. A Java UDF running inside
Hive implements the exact canonical parser. A native LF-only input reader preserves
record boundaries, including malformed CR-containing lines. Keep malformed flags and
reasons and calculate their count in Hive. Implement native HiveQL Q1, Q2 resource/host
then resource totals, and Q3 date/hour/host then hourly totals. Export native aggregate
rows as escaped JSON for transport; Python never computes Hive analytics.

Compare Hive with existing MapReduce and MongoDB without waiting for Pig. Deliver
runtime/build scripts, native source, SQL stages, regression tests, full-input SQL
equivalence evidence, and MapReduce/Hive report sections and demo walkthroughs. Mark
Hive complete only after actual native execution and full-input verification pass.

### Yashaswini

Maintain the PostgreSQL schema, transactional loader and backward-compatible migrations.
Keep incomplete/failed executions out of successful reports. Maintain run selection,
Q1–Q3 display and runtime/batch/malformed statistics in the separate SQL reporter.
Assemble everyone's report sections and coordinate the final live demonstration.

## Integration gates

1. Preserve the existing shared contract and working MapReduce/MongoDB baseline.
2. Each backend passes parsing, query, cross-batch host, zero-error-hour, partial-batch,
   file-boundary and native-failure tests, then loads PostgreSQL through the controller.
3. Abhinav compares all four engines: integer fields exactly, rates within 1e-9, with
   matching source hashes, parser version and per-batch counts. Owners fix failures.
4. Run batch sizes 100000 and 500000, three successful repetitions per backend/size,
   sequentially on one machine with rotated backend order. Record versions/modes and
   median measured runtimes; distinguish failed runs from successful measurements.

Use descriptive names, small functions and separate query stages. Owners review changes
to shared interfaces. Publish small tested commits on main without rewriting history.
Keep credentials, raw files and runtime caches out of Git.

## Final submission

Submit all four backends' source/scripts, the repository link, PostgreSQL schema/load
scripts, compact PDF report and team video. Include additional outputs only if asked.
The report covers architecture, parsing, implementation choices, batching, correctness,
runtime and suitability. The video shows selection, live execution, SQL storage and
reporting; all four members participate with names and webcams visible.
