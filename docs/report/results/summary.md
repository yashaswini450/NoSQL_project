# Backend comparison

Generated 2026-11-30T15:33:31+00:00 by scripts/run_experiments.py.

## Environment (all backends on this one machine)

| Item | Value |
|---|---|
| CPU | 12th Gen Intel(R) Core(TM) i5-12450H (12 logical CPUs) |
| Memory visible to the run | 7.6 GiB |
| OS | Linux-6.18.33.2-microsoft-standard-WSL2-x86_64-with-glibc2.43 (WSL2) |
| Python | 3.14.4 |
| Code | 10a6dc3ce552831ce3111112035eef35fe83782b |
| Input | NASA_access_log_Jul95, NASA_access_log_Aug95 |

| File | Lines | sha256 |
|---|---:|---|
| NASA_access_log_Jul95 | 1,891,715 | `96551161b5bdcaacbc3c17fa108191c478fb35dfe87895c16e34a8f6552bf29a` |
| NASA_access_log_Aug95 | 1,569,898 | `c656a5665fcf9c8442bc9e09762de1411f1b97e7bbee65803c6738cdde4cf302` |

## Runtime (t_start -> final PostgreSQL COMMIT)

Median of 3 successful runs per backend and batch size; backend order rotated each repetition; failed attempts excluded.

| Batch size | Backend | Median s | Min s | Max s | Runs | Failed | Records/s | Batches | Avg batch | Malformed | Engine |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 100,000 | mongodb | 118.80 | 112.86 | 125.15 | 3 | 0 | 29,138 | 35 | 98,903.23 | 26 | mode standalone mongod (wiredTiger), mongodb 8.0.17 |
| 100,000 | mapreduce | 624.58 | 622.40 | 633.26 | 3 | 0 | 5,542 | 35 | 98,903.23 | 26 | mode Streaming LocalJobRunner, hadoop Hadoop 3.3.6 |
| 100,000 | pig | 263.32 | 262.63 | 277.84 | 3 | 0 | 13,146 | 35 | 98,903.23 | 26 | pig Apache Pig version 0.18.0, java openjdk version "1.8.0_514", mode Pig local (MapReduce LocalJobRunner), hadoop Hadoop 3.3.6, parser nasa-log-v2 |
| 100,000 | hive | 361.08 | 354.07 | 363.81 | 3 | 0 | 9,587 | 35 | 98,903.23 | 26 | hive 4.0.1 r3af4517eb8cfd9407ad34ed78a0b48b57dfaa264, mode HiveServer2 / Tez local, parser nasa-log-v2 |
| 500,000 | mongodb | 129.46 | 121.14 | 130.75 | 3 | 0 | 26,739 | 7 | 494,516.14 | 26 | mode standalone mongod (wiredTiger), mongodb 8.0.17 |
| 500,000 | mapreduce | 590.09 | 578.62 | 590.30 | 3 | 0 | 5,866 | 7 | 494,516.14 | 26 | mode Streaming LocalJobRunner, hadoop Hadoop 3.3.6 |
| 500,000 | pig | 153.71 | 146.32 | 158.95 | 3 | 0 | 22,521 | 7 | 494,516.14 | 26 | pig Apache Pig version 0.18.0, java openjdk version "1.8.0_514", mode Pig local (MapReduce LocalJobRunner), hadoop Hadoop 3.3.6, parser nasa-log-v2 |
| 500,000 | hive | 254.19 | 243.70 | 282.81 | 3 | 0 | 13,618 | 7 | 494,516.14 | 26 | hive 4.0.1 r3af4517eb8cfd9407ad34ed78a0b48b57dfaa264, mode HiveServer2 / Tez local, parser nasa-log-v2 |

## Result equivalence

22/22 successful runs matched the first successful run of their batch size (sources and sha256, parser version, per-batch counts, every Q1-Q3 column; error_rate within 1e-9).


## Failed attempts (kept separate, not in the medians)

None.

## Execution order

| # | Batch size | Rep | Order | Backend | Status | Runtime s | Run ID |
|---:|---:|---:|---:|---|---|---:|---|
| 1 | 100,000 | 1 | 1 | mongodb | SUCCESS | 112.86 | 14293737e4684beab95647633f2a0496 |
| 2 | 100,000 | 1 | 2 | mapreduce | SUCCESS | 622.40 | 380f797115294f23b3f23d02f3b06b9c |
| 3 | 100,000 | 1 | 3 | pig | SUCCESS | 262.63 | f4ae534a42c54ed1b38dbd79c41b4fc1 |
| 4 | 100,000 | 1 | 4 | hive | SUCCESS | 363.81 | b057f3c677b5488aa3e62c23a1146bbd |
| 5 | 100,000 | 2 | 1 | mapreduce | SUCCESS | 633.26 | 553cfc9ae5644606899ceb857d66ce7a |
| 6 | 100,000 | 2 | 2 | pig | SUCCESS | 263.32 | 03d7ff9db4864c98834efeac3ce4c956 |
| 7 | 100,000 | 2 | 3 | hive | SUCCESS | 361.08 | 0dbc1f8a59f74887bd208e110ddfed6c |
| 8 | 100,000 | 2 | 4 | mongodb | SUCCESS | 125.15 | 77babb429d634a319be0d78ded7d5d6b |
| 9 | 100,000 | 3 | 1 | pig | SUCCESS | 277.84 | f2eabd1542954963a6438c26514dbe5e |
| 10 | 100,000 | 3 | 2 | hive | SUCCESS | 354.07 | 0b33a130b4b44b98b6c86e7fca343813 |
| 11 | 100,000 | 3 | 3 | mongodb | SUCCESS | 118.80 | b3185cd298844b7c886dd2bf5333117d |
| 12 | 100,000 | 3 | 4 | mapreduce | SUCCESS | 624.58 | f023c5440d534a87b36a986d5c65662c |
| 13 | 500,000 | 1 | 1 | mongodb | SUCCESS | 121.14 | c6b7d673c83347c59c5e28a9ec7ab365 |
| 14 | 500,000 | 1 | 2 | mapreduce | SUCCESS | 590.30 | ef5f52132eb246c8b238f2a9441af46b |
| 15 | 500,000 | 1 | 3 | pig | SUCCESS | 153.71 | de35601738ac4980969a0e8ac0a82e8d |
| 16 | 500,000 | 1 | 4 | hive | SUCCESS | 282.81 | 6680b4bb421a47bb86ac644963ae30ae |
| 17 | 500,000 | 2 | 1 | mapreduce | SUCCESS | 578.62 | e570e29148af462ca19830ee0423b00a |
| 18 | 500,000 | 2 | 2 | pig | SUCCESS | 158.95 | 0301c9c430cc4ecb800ed0a9837908f7 |
| 19 | 500,000 | 2 | 3 | hive | SUCCESS | 243.70 | cfa5b7ba950d4305a11f93cb53725618 |
| 20 | 500,000 | 2 | 4 | mongodb | SUCCESS | 130.75 | 6ec3ff07562f48839fd952d4b5082a14 |
| 21 | 500,000 | 3 | 1 | pig | SUCCESS | 146.32 | 7d68b2b938024f688f7a74bf15837ac8 |
| 22 | 500,000 | 3 | 2 | hive | SUCCESS | 254.19 | 2c9cd5bef1bf4f06afa3045671f85b7e |
| 23 | 500,000 | 3 | 3 | mongodb | SUCCESS | 129.46 | a54430f8b1d845cca685aeb6e7997061 |
| 24 | 500,000 | 3 | 4 | mapreduce | SUCCESS | 590.09 | a89172b22b92488bb3fa05bcc0ff106a |
