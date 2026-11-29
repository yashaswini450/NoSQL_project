"""Compare completed runs using only their stored SQL results and metadata."""
import json
from decimal import Decimal

QUERIES = {
    "q1_daily_traffic_summary": ("log_date, status_code, request_count, total_bytes", 2),
    "q2_top_requested_resources": ("resource_path, request_count, total_bytes, distinct_host_count", 1),
    "q3_hourly_error_analysis": ("log_date, log_hour, error_request_count, total_request_count, error_rate, distinct_error_hosts", 2),
}


def run_metadata(loader, run_id):
    placeholder = "%s" if loader.backend == "postgresql" else "?"
    cursor = loader.conn.cursor()
    cursor.execute(f"SELECT * FROM etl_run_metadata WHERE run_id={placeholder}", (run_id,))
    row = cursor.fetchone()
    if row is None:
        raise ValueError(f"Unknown run: {run_id}")
    metadata = dict(zip((col[0] for col in cursor.description), row))
    config = metadata["config"]
    metadata["config"] = json.loads(config) if isinstance(config, str) else config
    return metadata


def compare_runs(loader, run_a, run_b):
    runs = [run_metadata(loader, run_id) for run_id in (run_a, run_b)]
    for run in runs:
        if run["status"] != "SUCCESS" or run["config"].get("result_scope") != "FINAL":
            raise ValueError("Comparison requires two completed runs with explicit final scope")
    for field in ("configured_batch_size", "total_batches", "total_records_processed",
                  "valid_records_count", "malformed_record_count"):
        if runs[0][field] != runs[1][field]:
            raise ValueError(f"Run metadata differs: {field}")
    for field in ("sources", "parser_version"):
        if runs[0]["config"][field] != runs[1]["config"][field]:
            raise ValueError(f"Input or parsing contract differs: {field}")
    all_equal = True
    placeholder = "%s" if loader.backend == "postgresql" else "?"
    for table, (columns, key_length) in QUERIES.items():
        outputs = []
        for run in runs:
            cursor = loader.conn.cursor()
            cursor.execute(f"SELECT {columns} FROM {table} WHERE run_id={placeholder} AND batch_id={placeholder}",
                           (run["run_id"], run["config"]["result_batch_id"]))
            rows = cursor.fetchall()
            outputs.append({tuple(row[:key_length]): tuple(row[key_length:]) for row in rows})
        equal = outputs[0].keys() == outputs[1].keys()
        if equal:
            for key, values in outputs[0].items():
                other = outputs[1][key]
                for index, (left, right) in enumerate(zip(values, other)):
                    is_rate = table.startswith("q3") and index == 2
                    if is_rate:
                        matches = abs(Decimal(str(left))-Decimal(str(right))) <= Decimal("1e-9")
                    else:
                        matches = left == right
                    if not matches:
                        equal = False
        # Nonempty valid input must not pass because both engines saved no output.
        if runs[0]["valid_records_count"] and not outputs[0]:
            equal = False
        print(f"{table}: {'PASS' if equal else 'FAIL'} ({len(outputs[0])}/{len(outputs[1])} rows)")
        all_equal &= equal
    return all_equal
