"""Run the same input through several backends and prove their stored results match.

python verify_equivalence.py --input Jul95 Aug95 --batch-size 500000
python verify_equivalence.py --input Jul95 --batch-size 100000 --pipelines mongodb mapreduce
python verify_equivalence.py --input Jul95 --batch-size 100000 --skip-unavailable --output eq.json
python verify_equivalence.py --runs FIRST_RUN_ID SECOND_RUN_ID [MORE_RUN_IDS ...]

Every run goes through the normal controller (main.run) and PostgreSQL. Each later run
is compared with the first successful one: same source files and sha256, parser
version, batch size, per-batch valid/malformed counts, and every Q1-Q3 column
(integers exactly, error_rate within 1e-9). Differences are listed row by row so a
backend owner can reproduce them from the run IDs.

Exit status: 0 all compared backends equivalent, 1 a difference or backend failure,
2 invalid arguments or no usable comparison.
"""
import argparse
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import sys

from db.postgres_loader import DEFAULT_PG_DSN, RelationalResultLoader
from db.verify_runs import compare_runs, diff_runs, run_metadata
from main import PIPELINES, load_pipeline, run

ALL_PIPELINES = ["mongodb", "mapreduce", "pig", "hive"]


def build_arg_parser():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--input", nargs="+", help="unchanged decompressed raw NASA files, in order")
    mode.add_argument("--runs", nargs="+", help="two or more completed run IDs in PostgreSQL")
    parser.add_argument("--batch-size", type=int, help="required with --input; raw lines per batch")
    parser.add_argument("--pipelines", nargs="+", choices=sorted(PIPELINES), default=ALL_PIPELINES,
                        help="engines for --input, in run order (default: all four)")
    parser.add_argument("--skip-unavailable", action="store_true",
                        help="skip engines whose adapter or Python dependency is missing instead of stopping")
    parser.add_argument("--dsn", default=DEFAULT_PG_DSN, help="PostgreSQL DSN, or set POSTGRES_DSN")
    parser.add_argument("--output", type=Path, help="optional JSON report with run IDs and row-level differences")
    return parser


def _validate(args):
    if args.input:
        if args.batch_size is None or args.batch_size <= 0:
            raise ValueError("--input requires a positive --batch-size")
        if len(args.pipelines) < 2 or len(set(args.pipelines)) != len(args.pipelines):
            raise ValueError("Choose at least two different pipelines")
        for source in args.input:
            if not Path(source).is_file():
                raise ValueError(f"Input file not found: {source}")
    else:
        if len(args.runs) < 2 or len(set(args.runs)) != len(args.runs):
            raise ValueError("Provide at least two different run IDs")
        if args.batch_size is not None:
            raise ValueError("--batch-size applies to --input; stored runs contain their own batch metadata")


def execute_backends(args):
    """Run each backend once; a failing backend is recorded and the others continue."""
    backends = []
    engines = []
    for name in args.pipelines:  # fail fast (or skip) before any expensive run
        try:
            engines.append((name, load_pipeline(name)))
        except RuntimeError as error:
            if not args.skip_unavailable:
                raise
            backends.append({"pipeline": name, "status": "SKIPPED", "error": str(error)})
            print(f"[skip] {name}: {error}", flush=True)
    for name, engine in engines:
        options = argparse.Namespace(pipeline=name, input=args.input, batch_size=args.batch_size,
                                     dsn=args.dsn, dry_run=False)
        print(f"=== {name}: batch size {args.batch_size:,}", flush=True)
        try:
            run_id, runtime = run(options, pipeline=engine)[:2]
            backends.append({"pipeline": name, "status": "SUCCESS", "run_id": run_id,
                             "runtime_seconds": round(runtime, 4)})
        except Exception as error:  # recorded in etl_run_failures by main.run
            backends.append({"pipeline": name, "status": "FAILED", "error": f"{type(error).__name__}: {error}"})
            print(f"[FAILED] {name}: {type(error).__name__}: {error}", flush=True)
    return backends


def compare_all(loader, run_ids):
    """Compare every run with the first one; never stop at the first difference."""
    baseline = run_ids[0]
    comparisons = []
    for other in run_ids[1:]:
        print(f"Comparing {baseline} with {other}", flush=True)
        entry = {"baseline": baseline, "other": other}
        output = io.StringIO()
        try:
            with redirect_stdout(output):
                entry["equivalent"] = compare_runs(loader, baseline, other)
        except ValueError as error:  # metadata, provenance or accounting mismatch
            entry.update(equivalent=False, reason=str(error))
        finally:
            loader.conn.rollback()
        entry["detail"] = output.getvalue().strip().splitlines()
        for line in entry["detail"]:
            print("  " + line)
        if not entry["equivalent"]:
            if "reason" in entry:
                print(f"  FAIL: {entry['reason']}")
            else:
                entry["differences"] = diff_runs(loader, baseline, other)
                loader.conn.rollback()
                for query, found in entry["differences"].items():
                    counts = (found["only_in_a_count"], found["only_in_b_count"], found["different_count"])
                    if any(counts):
                        print(f"  {query}: {counts[0]} keys only in baseline, {counts[1]} only in other, "
                              f"{counts[2]} rows differ; e.g. {found['different'][:1] or found['only_in_a'][:1] or found['only_in_b'][:1]}")
        comparisons.append(entry)
    return comparisons


def _provenance(loader, run_id):
    meta = run_metadata(loader, run_id)
    loader.conn.rollback()
    config = meta["config"]
    return {"pipeline": meta["pipeline_name"], "parser_version": config.get("parser_version"),
            "engine": config.get("engine"), "sources": config.get("sources"),
            "batch_size": meta["configured_batch_size"], "batches": meta["total_batches"],
            "records": meta["total_records_processed"], "malformed": meta["malformed_record_count"],
            "runtime_seconds": float(meta["runtime_seconds"]), "status": meta["status"]}


def verify(args):
    _validate(args)
    backends = execute_backends(args) if args.input else [{"status": "SUCCESS", "run_id": r} for r in args.runs]
    run_ids = [b["run_id"] for b in backends if b["status"] == "SUCCESS"]
    loader = RelationalResultLoader(pg_dsn=args.dsn)
    try:
        if len(run_ids) < 2:
            comparisons = []
            print(f"Only {len(run_ids)} successful run(s); at least two are needed to compare.")
        else:
            comparisons = compare_all(loader, run_ids)
        provenance = {run_id: _provenance(loader, run_id) for run_id in run_ids}
    finally:
        loader.close()
    failed = [b for b in backends if b["status"] == "FAILED"]
    passed = len(run_ids) >= 2 and not failed and all(c["equivalent"] for c in comparisons)
    for backend in backends:
        if "pipeline" not in backend and backend.get("run_id") in provenance:
            backend["pipeline"] = provenance[backend["run_id"]]["pipeline"]
    print("\nSummary:")
    for backend in backends:
        detail = backend.get("run_id") or backend.get("error", "")
        print(f"  {backend.get('pipeline', '?'):<10} {backend['status']:<8} {detail}")
    if args.output:
        report = {"equivalent": passed, "batch_size": args.batch_size, "inputs": args.input,
                  "backends": backends, "comparisons": comparisons, "runs": provenance}
        args.output.write_text(json.dumps(report, indent=2, default=str)+"\n", encoding="utf-8")
        print(f"Report written to {args.output}")
    print("EQUIVALENT" if passed else "DIFFERENT")
    return passed, len(run_ids)


def main():
    parser = build_arg_parser()
    args = parser.parse_args()
    try:
        passed, compared = verify(args)
    except (ValueError, RuntimeError, OSError) as error:
        parser.exit(2, f"error: {error}\n")
    if compared < 2:
        return 2
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
