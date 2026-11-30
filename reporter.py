#!/usr/bin/env python3
"""
DAS 839 – NoSQL Systems (End Semester Project)
Member 4 Deliverable: Decoupled Reporting Module (`reporter.py`)

Specification Requirements (Page 2 & Page 3):
- Reads stored results from PostgreSQL AFTER the ETL run has finished
  (report rendering time is strictly EXCLUDED from the ETL runtime).
- Displays execution metadata of the run:
    * Selected pipeline (`mongodb`, `mapreduce`, `pig`, `hive`)
    * Run ID & Execution Timestamp
    * Query name
    * Runtime (seconds)
    * Batch ID (`1..k`) & Batch Size (`records processed per batch`)
    * Average Batch Size (`total_records_processed / number_of_non_empty_batches`)
    * Malformed-record count
- Displays the formatted results of:
    * Query 1: Daily Traffic Summary (`log_date, status_code, request_count, total_bytes`)
    * Query 2: Top Requested Resources (`resource_path, request_count, total_bytes, distinct_host_count`)
    * Query 3: Hourly Error Analysis (`log_date, log_hour, error_request_count, total_request_count, error_rate, distinct_error_hosts`)

Only runs with status SUCCESS are reported. Unfinished (FINALIZING/LEGACY) runs and
failed executions (etl_run_failures) are listed separately with --include-failed.

Examples:
  python reporter.py                          # latest successful run of any backend
  python reporter.py --pipeline mongodb       # latest successful MongoDB run
  python reporter.py --run-id <id> --all-rows # one run, every result row
  python reporter.py --list-runs --include-failed
  python reporter.py --summary                # latest successful run per backend
"""

import argparse
import json
import sys
from typing import Any, Dict, List, Optional, Sequence, Tuple

from db.postgres_loader import REPORTABLE_STATUS, RelationalResultLoader

PIPELINE_NAMES = ["mongodb", "mapreduce", "pig", "hive"]
WIDTH = 106


class ReportError(Exception):
    """A user-facing reporting problem (unknown run, unfinished run, ...)."""


def _fetchall_dicts(loader: RelationalResultLoader, sql_pg: str, sql_sqlite: str, params: Tuple[Any, ...] = ()) -> List[Dict[str, Any]]:
    cur = loader.conn.cursor()
    query = sql_pg if loader.backend == "postgresql" else sql_sqlite
    cur.execute(query, params)
    cols = [desc[0] for desc in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def _same_sql(loader: RelationalResultLoader, sql: str, params: Tuple[Any, ...] = ()) -> List[Dict[str, Any]]:
    """Run SQL written with %s placeholders on either backend."""
    return _fetchall_dicts(loader, sql, sql.replace("%s", "?"), params)


def _format_table(headers: Sequence[str], rows: Sequence[Sequence[Any]]) -> str:
    str_rows = [[str(cell) for cell in r] for r in rows]
    widths = [len(h) for h in headers]
    for r in str_rows:
        for idx, cell in enumerate(r):
            widths[idx] = max(widths[idx], len(cell))

    sep = "+-" + "-+-".join("-" * w for w in widths) + "-+"
    head_line = "| " + " | ".join(h.ljust(widths[i]) for i, h in enumerate(headers)) + " |"
    lines = [sep, head_line, sep]
    for r in str_rows:
        lines.append("| " + " | ".join(r[i].ljust(widths[i]) for i in range(len(headers))) + " |")
    lines.append(sep)
    return "\n".join(lines)


def _config(run: Dict[str, Any]) -> Dict[str, Any]:
    config = run.get("config") or {}
    return json.loads(config) if isinstance(config, str) else config


RUN_COLUMNS = """run_id, pipeline_name, input_dataset, configured_batch_size,
               total_batches, total_records_processed, valid_records_count,
               malformed_record_count, avg_batch_size, runtime_seconds, executed_at, status, config"""


def list_runs(loader: RelationalResultLoader) -> List[Dict[str, Any]]:
    """Successful runs only, newest first."""
    return _same_sql(loader, f"""
        SELECT {RUN_COLUMNS}
        FROM etl_run_metadata
        WHERE status = %s
        ORDER BY executed_at DESC, run_id DESC;
    """, (REPORTABLE_STATUS,))


def list_unreportable_runs(loader: RelationalResultLoader) -> List[Dict[str, Any]]:
    """Runs that exist but are not SUCCESS (legacy rows or interrupted finalisation)."""
    return _same_sql(loader, f"""
        SELECT {RUN_COLUMNS}
        FROM etl_run_metadata
        WHERE status <> %s
        ORDER BY executed_at DESC, run_id DESC;
    """, (REPORTABLE_STATUS,))


def list_failures(loader: RelationalResultLoader) -> List[Dict[str, Any]]:
    return _same_sql(loader, """
        SELECT run_id, pipeline_name, input_dataset, configured_batch_size, batches_completed,
               records_read, failed_stage, error_type, error_message, elapsed_seconds, failed_at
        FROM etl_run_failures
        ORDER BY failed_at DESC, failure_id DESC;
    """)


def select_run(loader: RelationalResultLoader, run_id: Optional[str] = None,
               pipeline_name: Optional[str] = None) -> Dict[str, Any]:
    """Explicit run, else latest successful run of a backend, else latest successful run."""
    runs = list_runs(loader)
    if run_id:
        for run in runs:
            if run["run_id"] == run_id:
                return run
        other = _same_sql(loader, "SELECT status FROM etl_run_metadata WHERE run_id = %s", (run_id,))
        if other:
            raise ReportError(f"Run '{run_id}' has status {other[0]['status']}; only SUCCESS runs are reported.")
        failed = _same_sql(loader, "SELECT failed_stage, error_type FROM etl_run_failures WHERE run_id = %s", (run_id,))
        if failed:
            raise ReportError(f"Run '{run_id}' FAILED during {failed[0]['failed_stage']} "
                              f"({failed[0]['error_type']}); it has no results.")
        raise ReportError(f"Run ID '{run_id}' not found in etl_run_metadata.")
    if pipeline_name:
        for run in runs:
            if run["pipeline_name"].lower() == pipeline_name.lower():
                return run
        raise ReportError(f"No successful runs found for pipeline '{pipeline_name}'.")
    if not runs:
        raise ReportError("No successful ETL runs found in the database. Run an ETL pipeline first.")
    return runs[0]


def _print_provenance(config: Dict[str, Any]) -> None:
    if config.get("parser_version"):
        print(f" Parser Version          : {config['parser_version']}")
    engine = config.get("engine") or {}
    if engine:
        print(f" Engine                  : {', '.join(f'{k}={v}' for k, v in engine.items())}")
    for source in config.get("sources") or []:
        digest = str(source.get("sha256", ""))[:16]
        records = source.get("records")
        extra = f"{int(records):,} lines, " if records is not None else ""
        print(f" Input File              : {source.get('name')}  ({extra}sha256 {digest}...)")


def _malformed_reasons(config: Dict[str, Any]) -> Dict[str, int]:
    totals: Dict[str, int] = {}
    for batch in (config.get("malformed_by_batch") or {}).values():
        for reason, count in (batch.get("malformed_reasons") or {}).items():
            totals[reason] = totals.get(reason, 0) + int(count)
    return totals


def _limit_clause(limit_rows: Optional[int]) -> Tuple[str, Tuple[Any, ...]]:
    return ("", ()) if not limit_rows else (" LIMIT %s", (limit_rows,))


def _query_header(title: str, p_name: str, run: Dict[str, Any], scope: str, batch_size: str, shown: int,
                  total: int) -> None:
    print("\n" + "-" * WIDTH)
    print(f" Query Name: {title}  |  Pipeline: {p_name}  |  Runtime: {float(run['runtime_seconds']):.4f}s\n"
          f" Batch ID  : {scope}  |  Batch Size: {batch_size}  |  "
          f"Avg Batch Size: {float(run['avg_batch_size']):,.2f}")
    if shown < total:
        print(f" Showing {shown} of {total} rows (use --all-rows or --limit N)")
    print("-" * WIDTH)


def _count(loader: RelationalResultLoader, table: str, run_id: str, batch_id: int) -> int:
    rows = _same_sql(loader, f"SELECT COUNT(*) AS n FROM {table} WHERE run_id = %s AND batch_id = %s",
                     (run_id, batch_id))
    return int(rows[0]["n"])


def display_run_report(
    loader: RelationalResultLoader,
    run_id: Optional[str] = None,
    pipeline_name: Optional[str] = None,
    batch_id: int = 0,
    limit_rows: Optional[int] = 20,
) -> None:
    """Print run metadata and Q1-Q3. limit_rows=None or 0 prints every Q1/Q3 row."""
    try:
        selected_run = select_run(loader, run_id, pipeline_name)
    except ReportError as error:
        print(f"[ERROR] {error}")
        return

    config = _config(selected_run)
    final_id = config.get("result_batch_id", 0)
    if config.get("result_scope") == "FINAL" and batch_id not in (0, final_id):
        raise ValueError("This run stores final results across all batches; per-batch query results are not stored")
    result_batch_id = final_id if batch_id == 0 else batch_id
    is_final = config.get("result_scope") == "FINAL" or batch_id == 0
    target_run_id = selected_run["run_id"]
    p_name = selected_run["pipeline_name"].upper()

    batches = _same_sql(loader, """
        SELECT batch_id, batch_size, valid_records, malformed_records, batch_runtime_seconds, executed_at
        FROM etl_batch_metadata
        WHERE run_id = %s
        ORDER BY batch_id ASC;
    """, (target_run_id,))

    batch_scope_str = (
        f"FINAL across batches 1..{selected_run['total_batches']} (stored batch_id={result_batch_id})"
        if is_final
        else f"Batch #{batch_id}"
    )

    print("=" * WIDTH)
    print(" MULTI-PIPELINE WEB SERVER LOG ANALYTICS — EXECUTION & QUERY REPORT")
    print("=" * WIDTH)
    print(f" Selected Pipeline       : {p_name}")
    print(f" Run Identifier (run_id) : {target_run_id}")
    print(f" Run Status              : {selected_run['status']}")
    print(f" Source Dataset          : {selected_run['input_dataset']}")
    print(f" Execution Timestamp     : {selected_run['executed_at']}")
    print(f" Total ETL Runtime       : {float(selected_run['runtime_seconds']):.4f} seconds  (t_start -> PostgreSQL COMMIT)")
    _print_provenance(config)
    print("-" * WIDTH)
    print(f" Configured Batch Size   : {int(selected_run['configured_batch_size']):,} records")
    print(f" Non-Empty Batches (k)   : {int(selected_run['total_batches'])} batches (Batch IDs 1..{selected_run['total_batches']})")
    print(f" Total Records Processed : {int(selected_run['total_records_processed']):,} records")
    print(f" Valid Parsed Records    : {int(selected_run['valid_records_count']):,} records")
    print(f" Malformed Record Count  : {int(selected_run['malformed_record_count']):,} records  (Tracked & Reported)")
    reasons = _malformed_reasons(config)
    if reasons:
        print(f" Malformed By Reason     : {', '.join(f'{k}={v:,}' for k, v in sorted(reasons.items()))}")
    print(f" Average Batch Size      : {float(selected_run['avg_batch_size']):,.2f} records/batch  (= {int(selected_run['total_records_processed']):,} / {int(selected_run['total_batches'])})")
    print("=" * WIDTH)

    if batches:
        print("\n[Per-Batch Execution Breakdown (Batch IDs 1..k)]")
        b_headers = ["batch_id", "batch_size", "valid_records", "malformed_records", "batch_runtime_sec"]
        b_rows = [
            [
                b["batch_id"],
                f"{int(b['batch_size']):,}",
                f"{int(b['valid_records']):,}",
                f"{int(b['malformed_records']):,}",
                f"{float(b['batch_runtime_seconds']):.4f}",
            ]
            for b in batches
        ]
        print(_format_table(b_headers, b_rows))

    selected_batch_size_display = (
        f"{int(selected_run['total_records_processed']):,} (across {selected_run['total_batches']} batches)"
        if is_final
        else next(
            (f"{int(b['batch_size']):,}" for b in batches if int(b["batch_id"]) == batch_id),
            str(selected_run["configured_batch_size"]),
        )
    )
    limit_sql, limit_params = _limit_clause(limit_rows)

    # QUERY 1: Daily Traffic Summary
    q1_rows = _same_sql(loader, f"""
        SELECT log_date, status_code, request_count, total_bytes
        FROM q1_daily_traffic_summary
        WHERE run_id = %s AND batch_id = %s
        ORDER BY log_date ASC, status_code ASC{limit_sql};
    """, (target_run_id, result_batch_id) + limit_params)
    _query_header("Query 1 - Daily Traffic Summary", p_name, selected_run, batch_scope_str,
                  selected_batch_size_display, len(q1_rows),
                  _count(loader, "q1_daily_traffic_summary", target_run_id, result_batch_id))
    print(_format_table(
        ["log_date", "status_code", "request_count", "total_bytes"],
        [[r["log_date"], r["status_code"], r["request_count"], r["total_bytes"]] for r in q1_rows]))

    # QUERY 2: Top Requested Resources (Top 20); byte-order tie-break like every engine
    q2_rows = _fetchall_dicts(loader, """
        SELECT resource_path, request_count, total_bytes, distinct_host_count
        FROM q2_top_requested_resources
        WHERE run_id = %s AND batch_id = %s
        ORDER BY request_count DESC, resource_path COLLATE "C" ASC
        LIMIT 20;
    """, """
        SELECT resource_path, request_count, total_bytes, distinct_host_count
        FROM q2_top_requested_resources
        WHERE run_id = ? AND batch_id = ?
        ORDER BY request_count DESC, resource_path ASC
        LIMIT 20;
    """, (target_run_id, result_batch_id))
    _query_header("Query 2 - Top Requested Resources (Top 20)", p_name, selected_run, batch_scope_str,
                  selected_batch_size_display, len(q2_rows), len(q2_rows))
    print(_format_table(
        ["rank", "resource_path", "request_count", "total_bytes", "distinct_host_count"],
        [[rank, r["resource_path"], r["request_count"], r["total_bytes"], r["distinct_host_count"]]
         for rank, r in enumerate(q2_rows, 1)]))

    # QUERY 3: Hourly Error Analysis (Status Codes 400-599)
    q3_rows = _same_sql(loader, f"""
        SELECT log_date, log_hour, error_request_count, total_request_count, error_rate, distinct_error_hosts
        FROM q3_hourly_error_analysis
        WHERE run_id = %s AND batch_id = %s
        ORDER BY log_date ASC, log_hour ASC{limit_sql};
    """, (target_run_id, result_batch_id) + limit_params)
    _query_header("Query 3 - Hourly Error Analysis", p_name, selected_run, batch_scope_str,
                  selected_batch_size_display, len(q3_rows),
                  _count(loader, "q3_hourly_error_analysis", target_run_id, result_batch_id))
    print(_format_table(
        ["log_date", "log_hour", "error_request_count", "total_request_count", "error_rate", "distinct_error_hosts"],
        [[r["log_date"], f"{int(r['log_hour']):02d}", r["error_request_count"], r["total_request_count"],
          f"{float(r['error_rate']):.6f}", r["distinct_error_hosts"]] for r in q3_rows]))
    print("=" * WIDTH)


def display_run_list(loader: RelationalResultLoader, include_failed: bool = False) -> None:
    runs = list_runs(loader)
    print(f"Successful runs ({len(runs)}):")
    print(_format_table(
        ["run_id", "pipeline", "batch_size", "batches", "records", "malformed", "avg_batch_size", "runtime_s", "executed_at"],
        [[r["run_id"], r["pipeline_name"], f"{int(r['configured_batch_size']):,}", r["total_batches"],
          f"{int(r['total_records_processed']):,}", r["malformed_record_count"],
          f"{float(r['avg_batch_size']):,.2f}", f"{float(r['runtime_seconds']):.4f}", r["executed_at"]]
         for r in runs]))
    if not include_failed:
        return
    unfinished = list_unreportable_runs(loader)
    print(f"\nNot reportable: unfinished or legacy runs ({len(unfinished)}):")
    print(_format_table(
        ["run_id", "pipeline", "status", "batch_size", "records", "executed_at"],
        [[r["run_id"], r["pipeline_name"], r["status"], r["configured_batch_size"],
          r["total_records_processed"], r["executed_at"]] for r in unfinished]))
    failures = list_failures(loader)
    print(f"\nFailed executions ({len(failures)}), no results stored:")
    print(_format_table(
        ["run_id", "pipeline", "batch_size", "batches_done", "failed_stage", "error", "failed_at"],
        [[f["run_id"], f["pipeline_name"], f["configured_batch_size"], f["batches_completed"],
          f["failed_stage"], f"{f['error_type']}: {str(f['error_message'])[:60]}", f["failed_at"]]
         for f in failures]))


def display_summary(loader: RelationalResultLoader) -> None:
    """Latest successful run per (backend, batch size): a side-by-side view for the demo."""
    latest: Dict[Tuple[str, int], Dict[str, Any]] = {}
    for run in list_runs(loader):  # newest first
        latest.setdefault((run["pipeline_name"], int(run["configured_batch_size"])), run)
    if not latest:
        print("No successful ETL runs found in the database. Run an ETL pipeline first.")
        return
    order = {name: index for index, name in enumerate(PIPELINE_NAMES)}
    rows = []
    for (pipeline, batch_size), run in sorted(latest.items(), key=lambda item: (item[0][1], order.get(item[0][0], 99))):
        rows.append([pipeline, f"{batch_size:,}", run["total_batches"], f"{int(run['total_records_processed']):,}",
                     f"{int(run['malformed_record_count']):,}", f"{float(run['avg_batch_size']):,.2f}",
                     f"{float(run['runtime_seconds']):.2f}", run["run_id"]])
    print("Latest successful run per backend and batch size:")
    print(_format_table(["pipeline", "batch_size", "batches", "records", "malformed", "avg_batch_size",
                         "runtime_s", "run_id"], rows))


def compare_two_runs(loader, run_a, run_b):
    from db.verify_runs import compare_runs
    return compare_runs(loader, run_a, run_b)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Decoupled Reporting Module for Multi-Pipeline Web Server Log Analytics")
    parser.add_argument("--run-id", type=str, default=None, help="Specific run_id to display")
    parser.add_argument("--pipeline", type=str, default=None, choices=PIPELINE_NAMES, help="Display latest successful run for selected pipeline")
    parser.add_argument("--batch-id", type=int, default=0, help="Batch ID (1..k) to display, or 0 for final results across all batches (default: 0)")
    rows = parser.add_mutually_exclusive_group()
    rows.add_argument("--limit", type=int, default=20, help="Q1/Q3 rows to print (default 20; Q2 always shows its top 20)")
    rows.add_argument("--all-rows", action="store_true", help="print every Q1/Q3 row")
    parser.add_argument("--list-runs", action="store_true", help="List successful runs in etl_run_metadata")
    parser.add_argument("--include-failed", action="store_true", help="With --list-runs: also list unfinished and failed runs")
    parser.add_argument("--summary", action="store_true", help="Latest successful run per backend and batch size")
    parser.add_argument("--compare", nargs=2, metavar=("RUN_ID_1", "RUN_ID_2"), help="Compare two runs in PostgreSQL for exact query output equivalence")
    parser.add_argument("--pg-dsn", type=str, default=None, help="PostgreSQL connection DSN")
    return parser


def main() -> int:
    parser = build_arg_parser()
    args = parser.parse_args()
    if args.limit is not None and args.limit < 0:
        parser.error("--limit must be zero or positive")
    if args.include_failed and not args.list_runs:
        parser.error("--include-failed is used with --list-runs")

    loader = RelationalResultLoader(pg_dsn=args.pg_dsn)
    try:
        loader.init_schema()
        if args.list_runs:
            display_run_list(loader, include_failed=args.include_failed)
        elif args.summary:
            display_summary(loader)
        elif args.compare:
            return 0 if compare_two_runs(loader, args.compare[0], args.compare[1]) else 1
        else:
            select_run(loader, args.run_id, args.pipeline)
            display_run_report(loader, run_id=args.run_id, pipeline_name=args.pipeline,
                               batch_id=args.batch_id, limit_rows=None if args.all_rows else args.limit)
        return 0
    except (ReportError, ValueError) as error:
        print(f"[ERROR] {error}", file=sys.stderr)
        return 1
    finally:
        loader.close()


if __name__ == "__main__":
    sys.exit(main())
