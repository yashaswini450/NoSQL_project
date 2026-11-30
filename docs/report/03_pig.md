# 3. Pig backend (Shrey)

`pipelines/pig_pipeline.py`, `pipelines/pig_runtime.py`, `pipelines/pig_native/`,
`scripts/setup_pig.py`, `tests/test_pig_pipeline.py`, `tests/integration_pig.py`

## Runtime

Apache Pig 0.18.0 in local mode (MapReduce LocalJobRunner) on Apache Hadoop 3.3.6 and
Java 8 (Temurin 8u514), all installed without sudo by `scripts/setup_pig.py` from
checksum-verified Apache/Adoptium archives. Pig 0.18.0's bundled `hadoop3-runtime` lacks
`commons-lang3` (even the stock `bin/pig -x local` fails with `NoClassDefFoundError`), so
the runtime uses a full Hadoop 3.3.6, the version Pig 0.18.0 is built against. The
adapter starts the JVM directly with the same classpath order `bin/pig` uses, so every
command is explicit and logged (`NNN-stage.command.json`). `setup()` checks the Pig,
Hadoop and Java versions and compiles the UDF jar (cached by source hash) before the
timer starts; `python -m pipelines.pig_runtime check` additionally runs a native smoke
test.

## Design

Pig does all parsing and analytics. Python writes each raw batch to a file, renders the
native scripts with run-specific paths, launches Pig and reads back small JSON results.

```text
pipelines/pig_native/
  LfLineLoader.java   LoadFunc: one chararray per LF-terminated raw line (ISO-8859-1)
  ParseLog.java       EvalFunc<Tuple>: canonical nasa-log-v2 rules -> typed outcome tuple
  parse_batch.pig     per batch: load, parse, stage outcomes, count malformed lines
  q1.pig q2.pig q3.pig  final queries over ALL staged batches (separate stages)
  inspect_parsed.pig  diagnostic export used only by the parser regression test
```

Each run has a private directory (`PIG_WORK_DIR/<run_id>`): rendered scripts, their
logs, per-batch counts and the final query outputs are kept as evidence; the staged
outcomes and temporary files are removed by `teardown()` after the timer
(`PIG_KEEP_RUN_DATA=1` keeps them).

### Per batch (timed)

`parse_batch.pig` runs once per batch:

1. **Extract:** `LOAD ... USING nasa.pig.LfLineLoader()` reads the unchanged raw lines.
   The loader wraps Hadoop's `LineRecordReader` with LF as the only delimiter, so a
   bare CR stays inside its line exactly as in the controller's batcher, and decodes
   bytes as ISO-8859-1 so each byte is one character.
2. **Transform:** `FOREACH ... GENERATE FLATTEN(NasaParse(line))` calls the Java UDF,
   which returns `(valid, reason, host, request_time, log_date, log_hour, http_method,
   resource_path, protocol_version, status_code, bytes_transferred)`. The UDF wraps the
   JVM port of the canonical parser that Hive also uses.
3. **Load (staging):** `STORE outcomes ... USING BinStorage()`: Pig's typed binary
   format, so no delimiter can collide with a tab or quote inside a resource path.
4. **Account:** in the same script (Pig's multi-query optimisation runs all three
   STOREs from one input scan), `GROUP flags ALL` gives `COUNT_STAR` input records and
   `SUM` of malformed flags, and `GROUP rejected BY reason` gives counts per reason.
   The adapter checks that Pig's input count equals the batch size and that the reasons
   add up to the malformed count, then returns that count to the controller.

### Queries (after the last batch, timed)

Each query is its own Pig script and its own native execution. Each one loads the
staged outcomes of every batch (an explicit list of batch directories 1..K) and keeps
`valid` records:

- **Q1** `GROUP records BY (log_date, status_code)` with `COUNT_STAR` and
  `SUM(bytes_transferred)`.
- **Q2** `GROUP records BY (resource_path, host)` (one row per globally distinct pair),
  then `GROUP resource_hosts BY resource_path`: `SUM` of requests and bytes and
  `COUNT_STAR` of pairs = exact distinct host count. Only then
  `ORDER BY request_count DESC, resource_path ASC` and `LIMIT 20`, so no resource is
  lost to a per-batch cut-off.
- **Q3** an `is_error` flag (`status_code >= 400 AND status_code <= 599`), then
  `GROUP BY (log_date, log_hour, host)` summing requests and errors, then
  `GROUP BY (log_date, log_hour)` summing both and counting hosts with errors > 0;
  `error_rate = (double) errors / (double) total`, unrounded. Every hour with a valid
  request is kept, including zero-error hours.

All aggregates are algebraic (`COUNT_STAR`, `SUM`), so Pig applies its combiner.
Results are written with Pig's native `JsonStorage`, which escapes resource paths and
keeps 64-bit integers exact; the adapter only checks each output's `_SUCCESS` marker,
reads the JSON rows and sorts them for display.

### Safety

- Pig substitutes `$parameters`, splits `LOAD` locations on commas and Hadoop expands
  glob characters. Run paths containing `, $ ' " \ * ? [ ] { }` or control characters
  are therefore rejected in `setup()` before timing (spaces are fine).
- Every native script is rendered from a template whose placeholders must exactly match
  the supplied values; no `$` reaches Pig.
- A non-zero Pig exit code, a missing `_SUCCESS` marker, a timeout
  (`PIG_SCRIPT_TIMEOUT_SECONDS`) or inconsistent counts fail the run; the controller
  rolls back SQL and records the failure.

## Correctness

- `tests/test_pig_pipeline.py` (no Pig needed): path safety, placeholder sets of every
  script, the global structure of Q2/Q3, the UDF schema, JSON transport of quotes, tabs
  and 2^63-1 bytes, Pig-computed batch accounting and its consistency checks, the order
  of final stages, cleanup, the parser-version gate and missing-runtime errors.
- `tests/integration_pig.py` (native Pig + PostgreSQL):
  - 48 edge cases (every malformed reason, byte limits, years 0000/9999, offsets,
    NUL/CR/DEL/non-ASCII/TAB inside lines, CRLF and CR CR LF endings, an empty line)
    parsed inside Pig equal `parser.py` field by field and reason by reason.
  - A deliberately broken Pig script must raise.
  - Two input files (the first with CRLF endings) at batch sizes 67 and 1000: status
    399/400/599/600, zero-error hours, hosts repeated across batches and files, and a
    resource that reaches the global top 20 only when both halves are combined. Results
    equal an independent Python oracle and, in PostgreSQL, the MapReduce baseline row
    for row (`compare_runs`).
  - An all-malformed input stores empty results with malformed = 2; an empty input is
    rejected and never stored as a successful run.

### Full official input (completion gate)

`python verify_equivalence.py --input NASA_access_log_Jul95 NASA_access_log_Aug95
--batch-size 100000 --pipelines pig mapreduce` on one WSL2 machine (Shrey's laptop;
the measured comparison in section 7 uses a different single laptop)
(evidence: `docs/report/evidence/pig_vs_mapreduce_full_input_B100000.json`):

| | Pig | MapReduce |
|---|---|---|
| run_id | `128b4f052bca49bda1db4663b638ca4b` | `3fa087a0e83e4decbdf0d29da41be1f6` |
| Batches / records | 35 / 3,461,613 | 35 / 3,461,613 |
| Malformed | 26 (22 `invalid_envelope`, 4 `invalid_request`) | 26 |
| Average batch size | 98,903.228571 | 98,903.228571 |
| Runtime (read to COMMIT) | 222.5 s | 281.9 s |

Both runs read files with the official sha256 values and the same parser version, and
every batch has the same valid/malformed split. All stored rows are equal:
Q1 288/288, Q2 20/20, Q3 1369/1369 (19 zero-error hours kept): **EQUIVALENT**.
Inside the Pig run, the 35 parse stages took 3.9-4.6 s each (148 s in total) and the
final Q1, Q2 and Q3 scripts 16 s, 37 s and 23 s. These are single functional runs,
not the medians of the measured experiment in section 7.

## Observations

- Per-batch cost is dominated by starting a Pig JVM and planning a local MapReduce job
  (a few seconds) plus one parse scan; larger batches amortise that fixed cost.
- Pig Latin expresses the two-level distinct counting and the global top 20 directly
  and readably (about 20 lines per query) and needs no hand-written shuffle code.
- The parsing UDF is the only Java; reusing the JVM parser shared with Hive kept the
  two JVM engines' parsing identical by construction.
- Difficulty met: Pig 0.18.0's incomplete bundled Hadoop runtime, Pig parameter and
  Hadoop glob syntax inside file paths, and preserving LF-only record boundaries
  (Pig's default text loaders also split on CR).
