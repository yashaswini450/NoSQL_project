"""Compare completed runs using only their stored SQL results and metadata."""
import json
from decimal import Decimal
from pipelines.contracts import RESULT_COLUMNS, RESULT_KEYS, validate_results

QUERY_TABLES = {"q1": "q1_daily_traffic_summary", "q2": "q2_top_requested_resources",
                "q3": "q3_hourly_error_analysis"}
QUERIES = {table: (", ".join(RESULT_COLUMNS[query]), len(RESULT_KEYS[query]))
           for query, table in QUERY_TABLES.items()}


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


def _batch_accounting(loader, run):
    placeholder = "%s" if loader.backend == "postgresql" else "?"
    cursor = loader.conn.cursor()
    cursor.execute(f"SELECT batch_id, batch_size, valid_records, malformed_records FROM etl_batch_metadata "
                   f"WHERE run_id={placeholder} ORDER BY batch_id", (run["run_id"],))
    rows = [tuple(row) for row in cursor.fetchall()]
    expected_count = run["total_batches"]
    if [row[0] for row in rows] != list(range(1, expected_count+1)):
        raise ValueError("Stored batch IDs are missing or nonsequential")
    for index, (_, size, valid, malformed) in enumerate(rows):
        if not 0 < size <= run["configured_batch_size"] or min(valid, malformed) < 0 or valid+malformed != size:
            raise ValueError("Stored batch counts do not reconcile")
        if index < len(rows)-1 and size != run["configured_batch_size"]:
            raise ValueError("A nonfinal stored batch is partial")
    for column, field in ((1, "total_records_processed"), (2, "valid_records_count"), (3, "malformed_record_count")):
        if sum(row[column] for row in rows) != run[field]:
            raise ValueError(f"Stored batch totals disagree with {field}")
    return rows


def compare_runs(loader, run_a, run_b):
    runs = [run_metadata(loader, run_id) for run_id in (run_a, run_b)]
    for run in runs:
        if run["status"] != "SUCCESS" or run["config"].get("result_scope") != "FINAL":
            raise ValueError("Comparison requires two completed runs with explicit final scope")
        if run["config"].get("result_batch_id") != run["total_batches"]:
            raise ValueError("Final result batch ID must equal K")
    for field in ("configured_batch_size", "total_batches", "total_records_processed",
                  "valid_records_count", "malformed_record_count"):
        if runs[0][field] != runs[1][field]:
            raise ValueError(f"Run metadata differs: {field}")
    for field in ("sources", "parser_version"):
        if runs[0]["config"][field] != runs[1]["config"][field]:
            raise ValueError(f"Input or parsing contract differs: {field}")
    if not runs[0]["config"]["sources"]:
        raise ValueError("Comparison requires source-file provenance")
    if _batch_accounting(loader, runs[0]) != _batch_accounting(loader, runs[1]):
        raise ValueError("Per-batch valid/malformed counts differ across engines")
    stored_results = []
    placeholder = "%s" if loader.backend == "postgresql" else "?"
    for run in runs:
        results = {}
        for query, table in QUERY_TABLES.items():
            columns, _ = QUERIES[table]
            cursor = loader.conn.cursor()
            cursor.execute(f"SELECT {columns} FROM {table} WHERE run_id={placeholder} AND batch_id={placeholder}",
                           (run["run_id"], run["config"]["result_batch_id"]))
            names = RESULT_COLUMNS[query]
            results[query] = [dict(zip(names, row)) for row in cursor.fetchall()]
        try:
            validate_results(results, run["valid_records_count"])
        except ValueError as error:
            print(f"Run {run['run_id']} has invalid results: {error}")
            return False
        stored_results.append(results)
    all_equal = True
    for query, table in QUERY_TABLES.items():
        columns, key_length = QUERIES[table]
        outputs = []
        for results in stored_results:
            rows = [tuple(row[field] for field in RESULT_COLUMNS[query]) for row in results[query]]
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
