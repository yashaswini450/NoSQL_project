"""Export a finished experiment and its stored query results as small CSV files.

python scripts/export_results.py --experiment ~/nasa-experiments/final --output docs/report/results

Reads only experiment.json (written by scripts/run_experiments.py) and PostgreSQL,
so every exported number is a stored measurement or a stored query result.

Files written:
  runs.csv         one row per timed attempt (successful and failed)
  summary.csv      median/min/max runtime per backend and batch size
  equivalence.csv  every successful run compared with its batch size's baseline
  q1_daily.csv     Q1 rows of the reference run (log_date, status_code, ...)
  q2_top20.csv     Q2 rows of the reference run, ranked
  q3_hourly.csv    Q3 rows of the reference run
  provenance.json  machine, inputs and the reference run used for q1-q3
"""
import argparse
import csv
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from db.postgres_loader import DEFAULT_PG_DSN, RelationalResultLoader  # noqa: E402
from db.verify_runs import run_metadata, stored_results  # noqa: E402

PIPELINE_ORDER = ["mongodb", "mapreduce", "pig", "hive"]


def write_csv(path, fields, rows):
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=fields, extrasaction="ignore", lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    print(f"{path.name}: {len(rows)} rows")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--experiment", type=Path, required=True, help="directory holding experiment.json")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--dsn", default=DEFAULT_PG_DSN)
    args = parser.parse_args()
    state = json.loads((args.experiment.expanduser()/"experiment.json").read_text(encoding="utf-8"))
    if "summary" not in state:
        raise SystemExit("error: the experiment has not finished (no summary yet)")
    out = args.output.expanduser()
    out.mkdir(parents=True, exist_ok=True)
    order = {name: i for i, name in enumerate(PIPELINE_ORDER)}

    write_csv(out/"runs.csv",
              ["seq", "batch_size", "repetition", "position", "pipeline", "attempt", "status",
               "runtime_seconds", "run_id", "error"],
              state["attempts"])

    summary = sorted(state["summary"], key=lambda r: (r["batch_size"], order.get(r["pipeline"], 9)))
    write_csv(out/"summary.csv",
              ["batch_size", "pipeline", "median_seconds", "min_seconds", "max_seconds", "successful_runs",
               "failed_attempts", "records_per_second", "records", "batches", "avg_batch_size", "malformed"],
              summary)

    loader = RelationalResultLoader(pg_dsn=args.dsn)
    try:
        write_csv(out/"equivalence.csv",
                  ["batch_size", "baseline_pipeline", "baseline", "other_pipeline", "other", "equivalent", "reason"],
                  state.get("equivalence", []))

        # Q1-Q3 are identical across engines (checked above); export the latest successful
        # run of the largest batch size as the reference copy.
        successes = [a for a in state["attempts"] if a["status"] == "SUCCESS"]
        reference = max(successes, key=lambda a: (a["batch_size"], a["seq"]))
        meta = run_metadata(loader, reference["run_id"])
        results = stored_results(loader, meta)
        loader.conn.rollback()
    finally:
        loader.close()

    write_csv(out/"q1_daily.csv", ["log_date", "status_code", "request_count", "total_bytes"],
              sorted(results["q1"], key=lambda r: (str(r["log_date"]), r["status_code"])))
    q2 = sorted(results["q2"], key=lambda r: (-r["request_count"], r["resource_path"]))
    write_csv(out/"q2_top20.csv", ["rank", "resource_path", "request_count", "total_bytes", "distinct_host_count"],
              [{"rank": i, **r} for i, r in enumerate(q2, 1)])
    write_csv(out/"q3_hourly.csv",
              ["log_date", "log_hour", "error_request_count", "total_request_count", "error_rate", "distinct_error_hosts"],
              sorted(({**r, "error_rate": f"{float(r['error_rate']):.12f}"} for r in results["q3"]),
                     key=lambda r: (str(r["log_date"]), r["log_hour"])))

    provenance = {"machine": state["machine"], "config": {k: v for k, v in state["config"].items() if k != "dsn"},
                  "started_at": state.get("started_at"), "finished_at": state.get("finished_at"),
                  "reference_run": {"run_id": reference["run_id"], "pipeline": reference["pipeline"],
                                    "batch_size": reference["batch_size"],
                                    "sources": meta["config"].get("sources"),
                                    "parser_version": meta["config"].get("parser_version")}}
    (out/"provenance.json").write_text(json.dumps(provenance, indent=2, default=str)+"\n", encoding="utf-8")
    print("provenance.json written")


if __name__ == "__main__":
    main()
