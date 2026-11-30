"""Run one native ETL engine and store its final Q1-Q3 results in PostgreSQL.

Setup is excluded from timing. The timed window starts before raw input is
read and ends after committing aggregate results and execution metadata.
"""

import argparse
import importlib
import sys
import time
import uuid
from datetime import datetime
from pathlib import Path

from db.postgres_loader import DEFAULT_PG_DSN, RelationalResultLoader
from parser import PARSER_VERSION
from pipelines.contracts import validate_results

from batcher import iter_batches, BatchStats

# Registry: CLI name -> "module:ClassName". Adding an engine =
# adding one line here + one class. main.py itself doesn't change.
PIPELINES = {
    "mongodb":   "pipelines.mongodb_pipeline:MongoDBPipeline",
    "mapreduce": "pipelines.mapreduce_pipeline:MapReducePipeline",
    "pig":       "pipelines.pig_pipeline:PigPipeline",          # Phase 2
    "hive":      "pipelines.hive_pipeline:HivePipeline",
}


def load_pipeline(name):
    module_name, class_name = PIPELINES[name].split(":")
    try:
        module = importlib.import_module(module_name)
    except ModuleNotFoundError as error:
        if error.name == module_name:
            raise RuntimeError(f"Pipeline '{name}' has no adapter yet: {module_name}") from error
        raise RuntimeError(f"Pipeline '{name}' needs missing dependency: {error.name}") from error
    return getattr(module, class_name)()


def build_arg_parser():
    ap = argparse.ArgumentParser(description="Multi-pipeline ETL for NASA HTTP logs")
    ap.add_argument("--pipeline", required=True, choices=sorted(PIPELINES),
                    help="exactly one execution engine")
    ap.add_argument("--batch-size", type=int, required=True,
                    help="number of raw log lines per batch (same B for all engines)")
    ap.add_argument("--input", required=True, nargs="+",
                    help="raw (decompressed) NASA log file(s)")
    ap.add_argument("--dsn", default=DEFAULT_PG_DSN,
                    help="PostgreSQL connection string")
    ap.add_argument("--dry-run", action="store_true",
                    help="skip PostgreSQL (testing only; runtime then excludes the load)")
    return ap


def _record_failure(loader, error, **details):
    """Keep failed runs visible to experiments without ever masking the original error."""
    try:
        loader.record_failure(error=error, **details)
    except Exception as logging_error:  # The database itself may be the failure.
        try:
            loader.conn.rollback()
        except Exception:
            pass
        print(f"[warning] could not record failed run {details['run_id']}: {logging_error}",
              file=sys.stderr, flush=True)


def run(args, pipeline=None, loader=None):
    if args.batch_size <= 0:
        raise ValueError("--batch-size must be positive")
    for source in args.input:
        if not Path(source).is_file():
            raise FileNotFoundError(source)
    pipeline = pipeline or load_pipeline(args.pipeline)
    run_id = uuid.uuid4().hex
    executed_at = datetime.now().astimezone().isoformat()
    stats = BatchStats()
    batches = []
    sources = []
    malformed = 0
    stage, start = "setup", None
    try:
        if loader is None and not args.dry_run:
            loader = RelationalResultLoader(pg_dsn=args.dsn)
        if loader is not None:
            loader.init_schema()
        pipeline.setup(run_id)
        start = time.perf_counter()  # Immediately before reading raw input.
        for batch in iter_batches(args.input, args.batch_size, source_manifest=sources):
            stage = f"batch {batch.batch_id}"
            batch_start = time.perf_counter()
            malformed_count = pipeline.process_batch(batch.batch_id, batch.lines)
            if type(malformed_count) is not int or not 0 <= malformed_count <= batch.size:
                raise RuntimeError("Engine returned invalid malformed accounting")
            stats.record(batch)
            malformed += malformed_count
            batches.append({"batch_id": batch.batch_id, "batch_size": batch.size,
                            "malformed_count": malformed_count, "runtime_seconds": time.perf_counter()-batch_start})
        if not stats.num_batches:
            raise ValueError("Input contains no records; no benchmark run was saved")
        stage = "finalize"
        results = pipeline.finalize()
        stage = "validate results"
        validate_results(results, stats.total_records-malformed)
        config = {"parser_version": PARSER_VERSION, "sources": sources,
                  "result_scope": "FINAL", "result_batch_id": stats.num_batches,
                  "covers_batches": [1, stats.num_batches],
                  "engine": getattr(pipeline, "engine_versions", {}),
                  "malformed_by_batch": getattr(pipeline, "batch_metadata", {})}
        if loader is not None:
            stage = "sql load"
            loader.write_run(run_id=run_id, pipeline_name=args.pipeline, executed_at=executed_at,
                batch_size=args.batch_size, num_batches=stats.num_batches,
                total_records=stats.total_records, malformed_record_count=malformed,
                batch_meta=batches, results=results, config=config)
            loader.commit()
        runtime = time.perf_counter()-start  # Final aggregate SQL commit is included.
        if loader is not None:
            stage = "record runtime"
            loader.save_runtime(run_id, runtime)
            loader.commit()
        label = "TEST ONLY (no SQL load)" if args.dry_run else "SUCCESS"
        print(f"{label} run_id={run_id} pipeline={args.pipeline} batches={stats.num_batches} "
              f"records={stats.total_records} malformed={malformed} "
              f"avg_batch_size={stats.average_batch_size:.6f} runtime={runtime:.4f}s", flush=True)
        return run_id, runtime, stats, malformed, results
    except BaseException as error:
        if loader is not None and loader.conn is not None:
            loader.conn.rollback()
            _record_failure(loader, error, run_id=run_id, pipeline_name=args.pipeline,
                            input_dataset=", ".join(Path(p).name for p in args.input),
                            batch_size=args.batch_size, batches_completed=stats.num_batches,
                            records_read=stats.total_records, stage=stage,
                            elapsed_seconds=None if start is None else time.perf_counter()-start)
        raise
    finally:
        try:
            pipeline.teardown()
        finally:
            if loader is not None:
                loader.close()


if __name__ == "__main__":
    run(build_arg_parser().parse_args())
