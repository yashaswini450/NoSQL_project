# 6. PostgreSQL schema, loading and reporting (Yashaswini)

`db/schema.sql`, `db/migrations/`, `db/postgres_loader.py`, `reporter.py`

## Schema

One typed table per query (allowed by the specification) instead of one generic
result table: every column has its real SQL type, there is no NULL padding, keys are
enforced, and engines can be compared with plain SQL.

| Table | Key | Purpose |
|---|---|---|
| `etl_run_metadata` | `run_id` | one row per run: pipeline, input files, batch size, batches, records, valid, malformed, average batch size, runtime, `executed_at`, `status`, `config` (JSON: parser version, file sha256s, engine versions, malformed reasons per batch) |
| `etl_batch_metadata` | `(run_id, batch_id)` | batch size, valid and malformed records and time of every batch 1..K |
| `q1_daily_traffic_summary` | `(run_id, batch_id, log_date, status_code)` | Q1 rows |
| `q2_top_requested_resources` | `(run_id, batch_id, resource_path)` | Q2 rows (20) |
| `q3_hourly_error_analysis` | `(run_id, batch_id, log_date, log_hour)` | Q3 rows; `error_rate NUMERIC(20,12)` |
| `etl_run_failures` | `failure_id` | failed executions: stage, batches done, records read, error |
| `schema_migrations` | `version` | applied migrations with checksums |

Every result row carries `pipeline_name`, `run_id`, `batch_id` and `executed_at`, as
required. Final results cover all batches and are stored at `batch_id = K` (the last
batch); `config.result_scope = "FINAL"` and `covers_batches = [1, K]` say so explicitly.
The view `etl_successful_runs` lists only complete runs.

## Migrations

`schema.sql` is migration 1; later changes are additive files `db/migrations/NNN_*.sql`
(002 adds the run-status constraint, the failure log, the view and an index). The
loader applies pending migrations in one transaction under an advisory lock and
records a checksum; editing an applied migration is refused, so every team member's
database has the same schema. Older databases upgrade in place and keep their rows
(status `LEGACY`, never reported). `python -m db.migrate --status` shows the state.

## Loading and the runtime boundary

Schema setup happens before the timer. Inside the timed window the controller calls
`write_run`, which validates batch accounting and the engine's results (columns,
types, Q1/Q3 totals equal the valid-record count), then inserts run metadata (status
`FINALIZING`), batch metadata and Q1-Q3 rows in **one transaction** and commits. The
timer stops right after that COMMIT. `save_runtime` then stores the measured runtime
and is the only step that sets `status = 'SUCCESS'`.

A failed run is rolled back completely and logged in `etl_run_failures` in a separate
transaction, so it can never appear as a result but experiments can still count it.
A process that dies between the two commits leaves a `FINALIZING` row, which the
reporter does not show.

## Reporter (separate, not timed)

`reporter.py` reads only SQL. It selects a run explicitly (`--run-id`), the latest
successful run of a backend (`--pipeline`), or the latest successful run overall, and
prints: pipeline, run ID, status, input files with sha256, parser and engine versions,
runtime, configured batch size, number of batches and IDs, records, valid and
malformed counts (with reasons), average batch size with its formula, a per-batch
table, and Q1-Q3 (Q2 ranked, ties in byte order like every engine). `--all-rows`
prints every Q1/Q3 row, `--summary` shows the latest run per backend and batch size,
and `--list-runs --include-failed` lists unfinished and failed runs separately.

## Tests

`tests/test_postgres_reporting.py` runs 15 tests against a real PostgreSQL server in
throwaway databases: migrations (fresh, idempotent, legacy upgrade, edited migration
refused, status constraint), a successful run's stored metadata and final scope, a
failed run logged and never reported, an interrupted finalisation, rollback of a
partial load, runtime only for `FINALIZING` runs, report contents, latest run per
backend, Q2 tie order, row limits, CLI exit codes, and SQL comparison of two runs.
