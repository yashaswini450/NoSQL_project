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

**Result (full input, one laptop).** Before the timed experiment, each backend ran
once on the complete July+August files at B = 500,000 (3,461,613 records, 7 batches,
26 malformed). All four stored results are identical: Q1 288/288 rows, Q2 20/20,
Q3 1,369/1,369, with matching file hashes, parser version (`nasa-log-v2`) and
per-batch valid/malformed counts
(`evidence/four_engine_equivalence_full_input_B500000.json`). MongoDB's native parser
was additionally checked line by line: all 3,461,613 lines give the same nine fields
or the same malformed reason as `parser.py`. Every one of the 24 timed runs below was
also compared with the first successful run of its batch size.

The 26 malformed lines are counted in their batches and excluded from Q1-Q3. The
reason for each is stored per run in `etl_run_metadata.config` and shown by the
reporter: 22 are `invalid_envelope` (the line does not have the host, timestamp,
quoted request, status layout, for example a truncated or binary request) and 4 are
`invalid_request` (the quoted request has no method and path).
Sample reporter output for every engine is in `docs/report/sample_outputs/`.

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

Median of three successful runs per cell (24 timed runs, none failed). Full per-run
data, run IDs and the environment are in `docs/report/results/summary.md` and
`runs.csv`.

| Batch size | Backend | Median s | Min s | Max s | Lines per second |
|---:|---|---:|---:|---:|---:|
| 100,000 | MongoDB | 118.8 | 112.9 | 125.2 | 29,138 |
| 100,000 | MapReduce | 624.6 | 622.4 | 633.3 | 5,542 |
| 100,000 | Pig | 263.3 | 262.6 | 277.8 | 13,146 |
| 100,000 | Hive | 361.1 | 354.1 | 363.8 | 9,587 |
| 500,000 | MongoDB | 129.5 | 121.1 | 130.8 | 26,739 |
| 500,000 | MapReduce | 590.1 | 578.6 | 590.3 | 5,866 |
| 500,000 | Pig | 153.7 | 146.3 | 159.0 | 22,521 |
| 500,000 | Hive | 254.2 | 243.7 | 282.8 | 13,618 |

Observations (each follows from the table):

- **MongoDB was fastest at both batch sizes** (118.8 s and 129.5 s). It was the only
  engine that got slightly slower with larger batches (+9%).
- **Larger batches helped the Hadoop-family engines.** Going from 35 to 7 batches cut
  Pig by 42% (263.3 to 153.7 s), Hive by 30% (361.1 to 254.2 s) and MapReduce by 6%
  (624.6 to 590.1 s). Pig, Hive and MapReduce start native jobs or scripts for every
  batch, so fewer batches means fewer starts; we did not instrument start-up cost, so
  this is the likely reason and not a measured one.
- **MapReduce was slowest at both sizes** (4.6x to 5.3x MongoDB's time). It runs a
  parsing job for every batch and five query jobs afterwards, each a separate Hadoop
  Streaming job over Python mappers and reducers.
- **Run-to-run spread was small.** The largest min-to-max spread is Hive at B = 500,000
  (243.7 to 282.8 s, 15% of the median); every other cell is 10.3% or less (MongoDB at B = 100,000) and most are under 8%.
- All numbers come from one laptop in WSL2 with every engine in local mode, so they
  compare the engines' single-machine behaviour and are not cluster results.
