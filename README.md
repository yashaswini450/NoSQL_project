# Multi-Pipeline ETL and Reporting for NASA Web Server Logs

DAS 839 NoSQL Systems, end-semester project. One tool runs the same ETL and analytics
workload on **MongoDB, Hadoop MapReduce, Apache Pig or Apache Hive**, stores the results
in **PostgreSQL**, and reports them with a separate SQL reporter.

**Video submission:** [Google Drive folder](https://drive.google.com/drive/folders/1buHUrSMW4eWH5j_QJnGvC2sAEtSYYO8C?usp=sharing)

| Member | Part |
|---|---|
| Shrey | Controller, batching, canonical parser, Pig backend |
| Abhinav | MongoDB backend, equivalence checks, experiments |
| Vishal | MapReduce and Hive backends |
| Yashaswini | PostgreSQL schema, loader, reporter |

## What it does

```
raw NASA logs ──> main.py ──> batcher (B lines, IDs 1..K) ──> one engine ──> PostgreSQL ··> reporter.py
                  │<──────────────── timed: open raw file ... final COMMIT ────────────────>│   (not timed)
```

- **Input:** the official `NASA_access_log_Jul95` and `NASA_access_log_Aug95` files,
  decompressed and otherwise unchanged (3,461,613 lines).
- **Parsing inside the engine:** nine fields per line (host, timestamp, log_date,
  log_hour, http_method, resource_path, protocol_version, status_code,
  bytes_transferred). Missing or `-` bytes count as 0; unparseable lines are counted
  as malformed with a reason, never dropped silently.
- **Queries, over all batches:**
  - Q1, daily traffic: requests and bytes per (log_date, status_code).
  - Q2, top 20 resources: requests, bytes and exact distinct hosts.
  - Q3, hourly errors: 400-599 requests, total requests, error rate and distinct error hosts per (log_date, log_hour).
- **Storage:** one PostgreSQL table per query plus run and batch metadata. Every row
  carries `pipeline_name`, `run_id`, `batch_id` and `executed_at`.

| Engine | Parsing runs as | Code |
|---|---|---|
| MongoDB | aggregation pipeline (`$regexFind`) on raw lines | `pipelines/mongodb_pipeline.py`, `mongodb_parser.py` |
| MapReduce | Python mapper in Hadoop Streaming | `pipelines/mapreduce_pipeline.py`, `mapreduce_tasks/` |
| Pig | Java EvalFunc UDF, LF-only loader | `pipelines/pig_pipeline.py`, `pig_native/` |
| Hive | Java GenericUDF, HiveServer2 + Tez local | `pipelines/hive_pipeline.py`, `hive_native/` |

## Run it

Setup for every engine on one Linux/WSL machine: [`docs/SETUP_WSL.md`](docs/SETUP_WSL.md).

```bash
python main.py --pipeline mongodb --batch-size 100000 \
    --input ~/nasa-data/NASA_access_log_Jul95 ~/nasa-data/NASA_access_log_Aug95
python reporter.py --pipeline mongodb          # report for the latest MongoDB run
python reporter.py --summary                   # latest run of every engine side by side
python reporter.py --list-runs --include-failed
python verify_equivalence.py --runs <run_id> <run_id> ...   # prove two or more runs give the same results
python scripts/run_experiments.py --input ...  # timed comparison (see below)
```

`--pipeline` is one of `mongodb`, `mapreduce`, `pig`, `hive`. Live demo steps are in
[`docs/DEMO.md`](docs/DEMO.md).

## Results

All four engines give identical results on the full input: 288 Q1 rows, 20 Q2 rows and
1,369 Q3 rows, with 26 malformed lines. Runtimes are measured on one laptop (Intel
Core i5-12450H, WSL2 Ubuntu), as the median of three runs each:

| Engine | 100,000 lines per batch (35 batches) | 500,000 lines per batch (7 batches) |
|---|---:|---:|
| MongoDB | **118.8 s** | **129.5 s** |
| Pig | 263.3 s | 153.7 s |
| Hive | 361.1 s | 254.2 s |
| MapReduce | 624.6 s | 590.1 s |

Runtime is measured from opening the raw file to the final PostgreSQL commit; 24 timed runs,
none failed, and each run's results were identical to its batch size's first run.

Full tables, run IDs and the method are in
[`docs/report/results/summary.md`](docs/report/results/summary.md) and
[`docs/report/07_verification_experiments.md`](docs/report/07_verification_experiments.md).

## Repository map

| Path | What |
|---|---|
| `main.py`, `batcher.py`, `parser.py` | controller, batch slicer, canonical parser (`nasa-log-v2`) |
| `pipelines/` | the four engine adapters, their native scripts/UDFs, and the shared result contract |
| `db/` | schema (`schema.sql` + `migrations/`), transactional loader, run comparison |
| `reporter.py` | separate SQL reporter |
| `verify_equivalence.py`, `scripts/run_experiments.py`, `scripts/export_results.py` | correctness checks, timed experiments, result export |
| `scripts/setup_*.py`, `scripts/mongodb_local.sh` | isolated, checksum-verified engine runtimes |
| `tests/` | unit tests (`python -m unittest discover -s tests -p 'test_*.py'`) and native integration tests (`python -m tests.integration_*`) |
| `docs/` | setup, demo runbook, report sections, evidence, measured results and sample reporter output |
| `docs/report/NASA_ETL_Report.pdf` | the compact report (built from `docs/report/0*.md` by `scripts/build_report.py`) |
| `mapper.py`, `reducer.py` | early Phase-1 Q1 prototype, superseded by `pipelines/mapreduce_tasks/` |
