# One-machine setup (WSL2 Ubuntu)

All four backends, PostgreSQL and the controller run on **one laptop inside one WSL2
Ubuntu instance**, so the runtime comparison measures the engines, not different
hardware or operating systems. Hadoop MapReduce and Hive need Linux, so this is the
environment everything uses.

Measured machine (record yours in the report if it differs):

| Item | Value |
|---|---|
| CPU | 12th Gen Intel Core i5-12450H, 8 cores / 12 threads |
| RAM | 15.7 GiB (WSL2 default: ~7.8 GiB visible to Linux) |
| OS | Windows 11 + WSL2 Ubuntu 26.04 |
| Python | 3.14 (virtual environment `~/.venvs/nasa`) |

Run every command below **inside WSL** (`wsl` from PowerShell), from the repository root.

## 1. Python environment

```bash
python3 -m venv ~/.venvs/nasa
~/.venvs/nasa/bin/pip install -r requirements.txt
source ~/.venvs/nasa/bin/activate
```

## 2. Raw data (official files only, unchanged)

Keep the data on the Linux filesystem (`~`), not on `/mnt/c` or `/mnt/d`; reading
through the Windows mount is several times slower and would distort timings.

```bash
mkdir -p ~/nasa-data && cd ~/nasa-data
curl -fLO https://ita.ee.lbl.gov/traces/NASA_access_log_Jul95.gz
curl -fLO https://ita.ee.lbl.gov/traces/NASA_access_log_Aug95.gz
gzip -dk NASA_access_log_Jul95.gz NASA_access_log_Aug95.gz
sha256sum NASA_access_log_Jul95 NASA_access_log_Aug95
```

Expected sha256 (every run stores these in `etl_run_metadata.config`):

```
96551161b5bdcaacbc3c17fa108191c478fb35dfe87895c16e34a8f6552bf29a  NASA_access_log_Jul95
c656a5665fcf9c8442bc9e09762de1411f1b97e7bbee65803c6738cdde4cf302  NASA_access_log_Aug95
```

## 3. PostgreSQL (results sink, shared by every backend)

Ubuntu's PostgreSQL server (`sudo apt install postgresql`) is enough. Give your Linux
user a role once, then connect over the local socket without a password:

```bash
sudo -u postgres createuser --superuser "$USER"     # once
createdb nosql_project
export POSTGRES_DSN='dbname=nosql_project'
python -m db.migrate                                # creates/upgrades the schema
```

`python -m db.migrate --status` lists applied migrations. Schema changes are new files
in `db/migrations/NNN_name.sql`; never edit one that has been applied.

## 4. MongoDB (no sudo)

```bash
bash scripts/mongodb_local.sh install   # official 8.0 tarball into ~/.local/share/nasa-phase1
bash scripts/mongodb_local.sh start     # 127.0.0.1:27017, WiredTiger cache fixed at 1.5 GB
export MONGO_URI=mongodb://127.0.0.1:27017
```

`stop` and `status` are also available. Each run uses its own collections and drops
them after the timer stops (`MONGO_KEEP_RUN_DATA=1` keeps them for inspection).

## 5. Hadoop MapReduce, Hive and Pig

Installed by their owners' instructions in this same WSL instance:

- MapReduce: Java + Apache Hadoop 3.3.6, `JAVA_HOME`/`HADOOP_HOME` (see `.env.example`),
  check with `python -m pipelines.hadoop_runner`.
- Hive: `python scripts/setup_hive.py`, then `python -m pipelines.hive_runtime check`.
- Pig: `python scripts/setup_pig.py` (Pig 0.18.0, its own Hadoop 3.3.6 and the Java 8
  JDK shared with Hive; no sudo), then `python -m pipelines.pig_runtime check`, which
  runs a native Pig smoke test of the LF-only loader and the parsing UDF.

## 6. Check everything

```bash
python -m unittest discover -s tests -p 'test_*.py'   # unit + PostgreSQL + MongoDB tests
python -m tests.integration_pig --baselines mapreduce  # native Pig + PostgreSQL vs MapReduce
python tests/verify_mongodb_pipeline.py --input ~/nasa-data/NASA_access_log_Jul95 --batch-size 100000
```

Tests that need a service they cannot reach are skipped, not failed; read the skip
reasons before trusting a green run.

## 7. Run, report, compare, measure

```bash
python main.py --pipeline mongodb --batch-size 100000 --input ~/nasa-data/NASA_access_log_Jul95 ~/nasa-data/NASA_access_log_Aug95
python reporter.py --pipeline mongodb            # separate, not timed
python reporter.py --summary                     # latest successful run per backend
python verify_equivalence.py --input ~/nasa-data/NASA_access_log_Jul95 ~/nasa-data/NASA_access_log_Aug95 \
       --batch-size 500000 --skip-unavailable --output .etl-runs/equivalence.json
python scripts/run_experiments.py --input ~/nasa-data/NASA_access_log_Jul95 ~/nasa-data/NASA_access_log_Aug95
```

During measured experiments keep the laptop on mains power, close other heavy
programs, and do not run two experiments at once.
