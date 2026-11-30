# 1. Architecture, controller and adapter interface (Shrey)

`main.py`, `pipelines/base.py`, `pipelines/contracts.py`

## One tool, four interchangeable engines

The project is one command-line tool. The user selects exactly one engine; everything
around the engine (reading, batching, timing, validation, SQL loading, reporting) is
shared code, so a comparison between engines compares only the engines.

```text
python main.py --pipeline {pig|mongodb|mapreduce|hive} --batch-size B --input Jul95 Aug95
        |
        v
  main.run()  -- setup (untimed): migrate schema, engine.setup(run_id)
        |
        |  t_start  (immediately before the first raw byte is read)
        v
  batcher.iter_batches()  -> Batch(batch_id=1..K, raw_lines)     raw lines, untouched
        |                                                       
        v
  engine.process_batch(batch_id, raw_lines) -> malformed count  parse + stage IN the engine
        |  (repeat for every batch)
        v
  engine.finalize() -> {"q1": rows, "q2": rows, "q3": rows}     global Q1-Q3 IN the engine
        |
        v
  contracts.validate_results()                                  shape and conservation checks
        |
        v
  RelationalResultLoader.write_run() + COMMIT  -> PostgreSQL
        |  t_end  (right after the aggregate COMMIT)
        v
  save runtime (untimed), engine.teardown()

python reporter.py --run-id ... | --pipeline ... | --summary     (separate, never timed)
```

## Adapter interface (Strategy pattern)

`main.py` holds a registry from CLI name to adapter class. Adding an engine is one
registry line plus one class; the controller never changes. Every adapter subclasses
`BaseETLPipeline`:

| Method | Contract |
|---|---|
| `setup(run_id)` | Validate dependencies and allocate run-private resources. Runs before the timer. Never touches another run's data. |
| `process_batch(batch_id, raw_lines)` | Receive one nonempty list of untouched raw lines (batch IDs strictly 1, 2, ...). Parse and stage them inside the engine. Return the integer malformed count, computed by the engine. |
| `finalize()` | Compute Q1-Q3 over **all** staged batches inside the engine and return rows with the shared `RESULT_COLUMNS`. |
| `teardown()` | Close resources and remove only this run's temporary data. Runs after the timer. |

`BaseETLPipeline.check_batch` rejects out-of-order, duplicate or empty batches and any
batch after finalization, so an adapter cannot silently double-count input.

The rule that makes the comparison fair: **Python only transports**. Adapters move raw
lines into the engine and final rows out of it; parsing, malformed counting, grouping,
distinct counting and ranking all happen in Pig Latin, MongoDB aggregation, Hadoop
jobs or HiveQL respectively.

## Guards between engine and database

- `validate_results` rejects incomplete or inconsistent native output before any SQL
  write: exactly the three queries with exactly their columns, integer counts and
  bytes, ISO dates, at most 20 Q2 rows with `1 <= distinct_host_count <= request_count`,
  `error_rate = errors / total` within 1e-9, no duplicate keys, and conservation laws:
  Q1 counts and Q3 totals must each add up to the valid-record count, and Q3 errors must
  equal Q1's 400-599 counts.
- The controller checks every malformed count is an integer in `[0, batch size]`.
- Run metadata records the parser version, each input file's sha256 and record count,
  engine versions and execution mode, and per-batch malformed reasons, so two runs can
  be proven comparable from the database alone.
- Any exception rolls back the SQL transaction and records the failure (stage, batches
  completed, records read, error) in `etl_run_failures`; a failed run can never appear
  as a successful report.

## Timing boundary

`t_start` is taken immediately before the batcher opens the first input file;
`t_end` immediately after the final aggregate COMMIT. Engine startup checks, schema
migration, downloads and installation happen before `t_start`; storing the measured
runtime itself, teardown and report rendering happen after `t_end`. Per-batch wall
times are stored too, so the report can show where time goes.
