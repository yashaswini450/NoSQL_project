"""Execute equivalent full-input experiments, or compare completed SQL runs.

python verify_equivalence.py --input Jul95 Aug95 --batch-size 500000
python verify_equivalence.py --runs FIRST_RUN_ID SECOND_RUN_ID
"""
import argparse
import json
from pathlib import Path

from db.postgres_loader import DEFAULT_PG_DSN, RelationalResultLoader
from db.verify_runs import compare_runs
from main import PIPELINES, load_pipeline, run


def build_arg_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--input", nargs="+", help="unchanged decompressed raw NASA files, in order")
    mode.add_argument("--runs", nargs="+", help="two or more completed run IDs in PostgreSQL")
    parser.add_argument("--batch-size", type=int, help="required with --input; raw lines per batch")
    parser.add_argument("--pipelines", nargs="+", choices=sorted(PIPELINES), default=["mapreduce", "mongodb"],
                        help="engines for --input; Pig/Hive work once their adapters are supplied")
    parser.add_argument("--dsn", default=DEFAULT_PG_DSN, help="PostgreSQL DSN, or set POSTGRES_DSN")
    parser.add_argument("--output", type=Path, help="optional JSON comparison summary")
    return parser


def verify(args):
    if args.input:
        if args.batch_size is None or args.batch_size <= 0:
            raise ValueError("--input requires a positive --batch-size")
        if len(args.pipelines) < 2 or len(set(args.pipelines)) != len(args.pipelines):
            raise ValueError("Choose at least two different pipelines")
        # Fail on a missing adapter/dependency before starting an expensive experiment.
        engines = [(name, load_pipeline(name)) for name in args.pipelines]
        run_ids = []
        for name, engine in engines:
            options = argparse.Namespace(pipeline=name, input=args.input, batch_size=args.batch_size,
                                         dsn=args.dsn, dry_run=False)
            run_ids.append(run(options, pipeline=engine)[0])
    else:
        if len(args.runs) < 2 or len(set(args.runs)) != len(args.runs):
            raise ValueError("Provide at least two different run IDs")
        if args.batch_size is not None:
            raise ValueError("--batch-size applies to --input; stored runs contain their own batch metadata")
        run_ids = args.runs
    loader = RelationalResultLoader(pg_dsn=args.dsn)
    try:
        passed = True
        for other in run_ids[1:]:
            print(f"Comparing {run_ids[0]} with {other}", flush=True)
            passed = compare_runs(loader, run_ids[0], other) and passed
    finally:
        loader.close()
    if args.output:
        args.output.write_text(json.dumps({"run_ids": run_ids, "equivalent": passed}, indent=2)+"\n",
                               encoding="utf-8")
    print("EQUIVALENT" if passed else "DIFFERENT")
    return passed


def main():
    parser = build_arg_parser()
    args = parser.parse_args()
    try:
        return 0 if verify(args) else 1
    except (ValueError, RuntimeError, OSError) as error:
        parser.exit(2, f"error: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
