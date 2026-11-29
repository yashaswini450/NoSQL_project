"""Shared result format for MapReduce, MongoDB and future Pig/Hive adapters.

Engines return final rows for all batches, never per-batch top-20 lists.
Validation checks native outputs; it does not parse or aggregate raw logs.
"""
from datetime import date
from decimal import Decimal
from numbers import Integral

RESULT_COLUMNS = {
    "q1": ("log_date", "status_code", "request_count", "total_bytes"),
    "q2": ("resource_path", "request_count", "total_bytes", "distinct_host_count"),
    "q3": ("log_date", "log_hour", "error_request_count", "total_request_count",
           "error_rate", "distinct_error_hosts"),
}
RESULT_KEYS = {"q1": ("log_date", "status_code"), "q2": ("resource_path",),
               "q3": ("log_date", "log_hour")}


def _integer(value, field, minimum=0, maximum=2**63-1):
    if isinstance(value, bool) or not isinstance(value, Integral) or not minimum <= value <= maximum:
        raise ValueError(f"{field} must be an integer in [{minimum}, {maximum}]")


def validate_results(results, valid_records):
    """Reject incomplete, duplicate or inconsistent native results before SQL loading."""
    _integer(valid_records, "valid_records")
    if not isinstance(results, dict) or set(results) != set(RESULT_COLUMNS):
        raise ValueError("Engine must return exactly q1, q2 and q3")
    for query, columns in RESULT_COLUMNS.items():
        rows = results[query]
        if not isinstance(rows, list):
            raise ValueError(f"{query} must be a list of row dictionaries")
        if bool(rows) != bool(valid_records):
            raise ValueError(f"{query} rows do not agree with the valid-record count")
        seen = set()
        for row in rows:
            if not isinstance(row, dict) or set(row) != set(columns):
                raise ValueError(f"{query} requires columns {columns}")
            if query != "q2":
                day = row["log_date"]
                if not isinstance(day, (str, date)) or str(date.fromisoformat(str(day))) != str(day):
                    raise ValueError("log_date must be an ISO calendar date")
            key = tuple(row[field] for field in RESULT_KEYS[query])
            try:
                if key in seen:
                    raise ValueError(f"Duplicate {query} key: {key}")
                seen.add(key)
            except TypeError as error:
                raise ValueError(f"Invalid {query} key: {key}") from error
            if query in ("q1", "q2"):
                _integer(row["request_count"], "request_count", 1, valid_records)
                _integer(row["total_bytes"], "total_bytes")
            if query == "q1":
                _integer(row["status_code"], "status_code", 0, 999)
            elif query == "q2":
                if not isinstance(row["resource_path"], str) or not row["resource_path"]:
                    raise ValueError("resource_path must be a nonempty string")
                _integer(row["distinct_host_count"], "distinct_host_count", 1, row["request_count"])
            else:
                _integer(row["log_hour"], "log_hour", 0, 23)
                total, errors = row["total_request_count"], row["error_request_count"]
                _integer(total, "total_request_count", 1, valid_records)
                _integer(errors, "error_request_count", 0, total)
                _integer(row["distinct_error_hosts"], "distinct_error_hosts", int(errors > 0), errors)
                rate = row["error_rate"]
                if isinstance(rate, bool) or not isinstance(rate, (float, Decimal, Integral)):
                    raise ValueError("error_rate must be numeric")
                rate = Decimal(str(rate))
                if (not rate.is_finite() or not 0 <= rate <= 1
                        or abs(rate-Decimal(int(errors))/int(total)) > Decimal("1e-9")):
                    raise ValueError("error_rate does not equal error requests / total requests")
    if len(results["q2"]) > 20:
        raise ValueError("Q2 must contain at most 20 resources")
    if sum(row["request_count"] for row in results["q1"]) != valid_records:
        raise ValueError("Q1 request counts do not account for every valid record")
    if sum(row["total_request_count"] for row in results["q3"]) != valid_records:
        raise ValueError("Q3 request counts do not account for every valid record")
    expected_errors = sum(row["request_count"] for row in results["q1"] if 400 <= row["status_code"] <= 599)
    if sum(row["error_request_count"] for row in results["q3"]) != expected_errors:
        raise ValueError("Q1 status counts and Q3 error counts disagree")
