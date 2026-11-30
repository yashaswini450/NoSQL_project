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


RATE_TOLERANCE = Decimal("1e-9")


def stored_results(loader, run):
    """Final Q1-Q3 rows of one run, read back from SQL as dictionaries."""
    placeholder = "%s" if loader.backend == "postgresql" else "?"
    results = {}
    for query, table in QUERY_TABLES.items():
        columns, _ = QUERIES[table]
        cursor = loader.conn.cursor()
        cursor.execute(f"SELECT {columns} FROM {table} WHERE run_id={placeholder} AND batch_id={placeholder}",
                       (run["run_id"], run["config"]["result_batch_id"]))
        results[query] = [dict(zip(RESULT_COLUMNS[query], row)) for row in cursor.fetchall()]
    return results


def _values_match(query, index, left, right):
    if query == "q3" and index == 2:  # error_rate, after the (log_date, log_hour) key
        return abs(Decimal(str(left))-Decimal(str(right))) <= RATE_TOLERANCE
    return left == right


def diff_runs(loader, run_a, run_b, limit=5):
    """Row-level differences between two stored runs, for reproducible failure reports.

    Returns {query: {"only_in_a": [...keys], "only_in_b": [...], "different": [...]}}
    with at most `limit` examples per list and the full counts.
    """
    runs = [run_metadata(loader, run_id) for run_id in (run_a, run_b)]
    outputs = [stored_results(loader, run) for run in runs]
    report = {}
    for query in QUERY_TABLES:
        key_length = len(RESULT_KEYS[query])
        maps = []
        for results in outputs:
            rows = [tuple(row[field] for field in RESULT_COLUMNS[query]) for row in results[query]]
            maps.append({tuple(map(str, row[:key_length])): row[key_length:] for row in rows})
        only_a = sorted(maps[0].keys()-maps[1].keys())
        only_b = sorted(maps[1].keys()-maps[0].keys())
        value_columns = RESULT_COLUMNS[query][key_length:]
        different = []
        for key in sorted(maps[0].keys() & maps[1].keys()):
            left, right = maps[0][key], maps[1][key]
            columns = [value_columns[i] for i, (x, y) in enumerate(zip(left, right))
                       if not _values_match(query, i, x, y)]
            if columns:
                different.append({"key": list(key), "columns": columns,
                                  "a": [str(v) for v in left], "b": [str(v) for v in right]})
        report[query] = {"only_in_a": [list(k) for k in only_a[:limit]], "only_in_a_count": len(only_a),
                         "only_in_b": [list(k) for k in only_b[:limit]], "only_in_b_count": len(only_b),
                         "different": different[:limit], "different_count": len(different)}
    return report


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
