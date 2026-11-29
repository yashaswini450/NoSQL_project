"""Q3: hourly counts, error rates and exact distinct error hosts."""
import json
import sys
from streaming_io import emit, grouped_values, records


def host_mapper():
    for record in records():
        is_error = int(400 <= record["status_code"] <= 599)
        emit([record["log_date"], record["log_hour"], record["host"]], [1, is_error])


def host_reducer():
    """Merge each host's hourly activity across every batch."""
    for key, values in grouped_values():
        total_requests = error_requests = 0
        for count, errors in values:
            total_requests += count
            error_requests += errors
        emit(key, [total_requests, error_requests])


def hour_mapper():
    for line in sys.stdin:
        key, value = line.rstrip("\n").split("\t", 1)
        date, hour, host = json.loads(key)
        total_requests, error_requests = json.loads(value)
        has_error = int(error_requests > 0)
        emit([date, hour], [total_requests, error_requests, has_error])


def hour_reducer():
    for (date, hour), values in grouped_values():
        total_requests = error_requests = distinct_error_hosts = 0
        for count, errors, error_host in values:
            total_requests += count
            error_requests += errors
            distinct_error_hosts += error_host
        emit("q3", {"log_date": date, "log_hour": hour,
                    "total_request_count": total_requests, "error_request_count": error_requests,
                    "error_rate": error_requests / total_requests,
                    "distinct_error_hosts": distinct_error_hosts})
