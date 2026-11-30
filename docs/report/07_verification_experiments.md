# 7. Correctness verification and experiments (Abhinav)

`verify_equivalence.py`, `db/verify_runs.py`, `scripts/run_experiments.py`

## Equivalence across backends

Two runs are equivalent only when, read back from PostgreSQL:

1. both are `SUCCESS` with final results stored at `batch_id = K`;
2. they read the same files with the same sha256 and the same parser version;
3. batch size, number of batches, records, valid and malformed totals match, and
   every batch has the same valid/malformed split;
4. every Q1-Q3 row matches: integers exactly, `error_rate` within 1e-9.

`verify_equivalence.py` runs the same input through every available backend via the
normal controller and compares each run with the first; differences are listed row
by row with run IDs so the backend owner can reproduce them.

<!-- RESULT: paste the equivalence summary for B = 100,000 and 500,000 -->

## Experimental method

- One laptop, all engines in one WSL2 Ubuntu instance (see `docs/SETUP_WSL.md` and
  the environment table in `summary.md`).
- Official July and August files, unchanged, in that order (3,461,613 records).
- Batch sizes 100,000 and 500,000; three successful runs per backend and batch size.
- Runs are sequential, each in a fresh process; backend order rotates every
  repetition; the input is pre-read before each batch-size block so every run starts
  with the same warm file cache.
- Runtime = raw-file open to final PostgreSQL COMMIT (stored by the controller);
  we report the median of three. Failed attempts are retried and listed separately.

## Results

<!-- RESULT: paste the runtime table from summary.md -->

| Batch size | Backend | Median s | Min s | Max s | Records/s |
|---:|---|---:|---:|---:|---:|
| 100,000 | MongoDB | | | | |
| 100,000 | MapReduce | | | | |
| 100,000 | Pig | | | | |
| 100,000 | Hive | | | | |
| 500,000 | MongoDB | | | | |
| 500,000 | MapReduce | | | | |
| 500,000 | Pig | | | | |
| 500,000 | Hive | | | | |

<!-- RESULT: observations, each backed by numbers above (effect of batch size, where
time goes per engine, run-to-run spread). -->
