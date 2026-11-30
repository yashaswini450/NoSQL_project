# 5. MapReduce and Hive backends (Vishal)

<!-- Draft written from the code on main for Vishal to review and extend. -->

`pipelines/mapreduce_pipeline.py`, `pipelines/hadoop_runner.py`, `pipelines/mapreduce_tasks/`,
`pipelines/hive_pipeline.py`, `pipelines/hive_runtime.py`, `pipelines/hive_native/`

## MapReduce (Hadoop Streaming, LocalJobRunner)

Both engines run real Hadoop 3.3.6 code; the Python driver only writes each raw batch
to a file, launches jobs and reads their final output.

**Per batch (timed):** a map-only Streaming job parses the batch. The mapper is
`parse_records.py`, which ships `parser.py` (the canonical `nasa-log-v2` contract)
with the job via `-files`, so MapReduce parses with exactly the reference rules. Each
input line becomes one JSON outcome: `{valid: true, record}` or
`{valid: false, reason}`. Hadoop's `textinputformat.record.delimiter=\n` keeps a bare
CR inside a line as data. The driver checks that the job emitted one outcome per
input line and reads the malformed count per reason; a Hadoop counter
(`Records/Malformed`) records it as well.

**After the last batch (timed), five jobs over all parsed batches:**

| Job | Map key | Reduce output |
|---|---|---|
| `q1-daily` | (log_date, status_code) | request_count, total_bytes |
| `q2-hosts` | (resource_path, host) | one row per globally unique pair with its requests and bytes |
| `q2-resources` | resource_path (each pair contributes 1 host) | totals per resource; the single reducer keeps a running top 20 ordered by (-request_count, resource_path) |
| `q3-hosts` | (log_date, log_hour, host) | requests and errors (400-599) per host and hour |
| `q3-hours` | (log_date, log_hour) | sums, hosts with errors > 0, error_rate |

Distinct counts are exact because the pair jobs deduplicate across every batch
before counting; the top 20 is selected only after complete resource totals exist.
Every job's command line, log and `_SUCCESS` marker are kept in the run directory,
and a non-zero exit, missing marker or timeout fails the run.

## Hive (Hive 4.0.1, HiveServer2 + Beeline, Tez local mode)

`setup()` (untimed) starts or reuses an isolated HiveServer2 with a Derby metastore,
compiles the Java UDF and input format, and creates a database per run.

**Per batch (timed):** the raw batch file is loaded unchanged into
`raw_logs PARTITION(batch_id)`, a one-column table read with `RegexSerDe '(?s)(.*)'`
and `nasa.LfTextInputFormat` (LF-only record boundaries). Then
`INSERT INTO parsed_logs PARTITION(batch_id) SELECT nasa_parse(raw)...` parses inside
Hive with a `GenericUDF` (`ParseLog`, built on `NasaParser.java`, a Java port of the
canonical parser that Pig also uses) into an ORC table that keeps valid records and
malformed reasons; `SELECT COUNT(*) ... WHERE NOT valid` gives the malformed count.

**After the last batch (timed):** three HiveQL statements over every partition:
Q1 `GROUP BY log_date, status_code`; Q2 `GROUP BY resource_path, host` inside
`GROUP BY resource_path` with `COUNT(*)` as the distinct host count, then
`ORDER BY request_count DESC, resource_path ASC LIMIT 20`; Q3 `GROUP BY log_date,
log_hour, host` inside `GROUP BY log_date, log_hour`, error_rate as a `DOUBLE`
division. Results are written by Hive through `JsonSerDe` external tables, so
resource names and 64-bit byte totals reach Python unchanged.

## Correctness

`tests/test_member3.py` (task-level shuffle tests), `tests/integration_member3.py` and
`tests/integration_hive.py` run the native engines on edge cases (47 field/reason
checks per engine), two files with CRLF, two batch sizes, repeated hosts, status
boundaries, zero-error hours, all-malformed and empty input, and compare the stored
SQL results with MongoDB.

## Observations

<!-- Vishal: setup effort (Hadoop/Hive/Tez/Java 8 versions), what was hard
(e.g. LocalJobRunner shuffle paths, Hive JSON export), and runtime notes from section 7. -->
