# Live demo runbook (Phase 2 video)

The spec asks the video to show: pipeline selection, at least one live run, results
stored in PostgreSQL, and the report with runtime and batch statistics. Every member
appears on camera with their name. Target length: about 10 minutes.

## Before recording (not on camera)

```bash
wsl
cd /mnt/d/Sem5/NoSql/project/NoSQL_project      # or your clone
source ~/.venvs/nasa/bin/activate
export POSTGRES_DSN='dbname=nosql_project' MONGO_URI=mongodb://127.0.0.1:27017
bash scripts/mongodb_local.sh start
python -m db.migrate --status                    # schema current
python -m pipelines.hadoop_runner                # Hadoop OK
python -m pipelines.hive_runtime check           # Hive OK
python -m pipelines.pig_runtime check            # Pig OK (native smoke test)
```

Run the full experiment beforehand (`scripts/run_experiments.py`), so the comparison
table exists before recording; a full July+August run takes minutes per backend.
For the live run use July only, or a batch size that finishes in a few minutes.

## On camera

| # | Who | What to show | Command |
|---|---|---|---|
| 1 | Shrey | Architecture and CLI: one tool, pick exactly one engine | `python main.py --help` |
| 2 | Shrey | Pig run, batch IDs printed as it goes | `python main.py --pipeline pig --batch-size 100000 --input ~/nasa-data/NASA_access_log_Jul95` |
| 3 | Abhinav | MongoDB run on the same input and batch size | `python main.py --pipeline mongodb --batch-size 100000 --input ~/nasa-data/NASA_access_log_Jul95` |
| 4 | Vishal | MapReduce and Hive runs (or one live, one from the experiment) | `--pipeline mapreduce` / `--pipeline hive` |
| 5 | Yashaswini | Results in PostgreSQL | `psql -d nosql_project -c "SELECT pipeline_name, run_id, total_batches, malformed_record_count, avg_batch_size, runtime_seconds FROM etl_successful_runs ORDER BY executed_at DESC LIMIT 8;"` |
| 6 | Yashaswini | Report for one run: metadata, per-batch table, Q1-Q3 | `python reporter.py --pipeline mongodb` |
| 7 | Yashaswini | Latest run per backend side by side | `python reporter.py --summary` |
| 8 | Abhinav | Engines give identical answers | `python verify_equivalence.py --runs <mongodb_run> <mapreduce_run> <pig_run> <hive_run>` |
| 9 | Abhinav | Measured comparison (median of 3, two batch sizes) | open `.etl-runs/experiments/<stamp>/summary.md` |
| 10 | All | Failures are visible, never reported as results | `python reporter.py --list-runs --include-failed` |

Point out while the report is on screen: runtime is measured from opening the raw
file to the final PostgreSQL COMMIT; average batch size = records / non-empty
batches (e.g. 1,891,715 / 19 = 99,563.95 for July at B = 100,000); malformed lines
are counted per batch and never enter Q1-Q3.

## If something breaks on camera

- `mongod is not running`: `bash scripts/mongodb_local.sh start`.
- A backend fails: show `reporter.py --list-runs --include-failed` (the failure is
  logged with its stage and error), then use that backend's run from the experiment.
- PostgreSQL connection refused: `sudo service postgresql start`.
