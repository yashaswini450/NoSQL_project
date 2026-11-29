"""Q1: (date, status) -> request count and total bytes."""
from streaming_io import emit, grouped_values, records


def mapper():
    for record in records():
        key = [record["log_date"], record["status_code"]]
        emit(key, [1, record["bytes_transferred"]])


def reducer():
    for (date, status), values in grouped_values():
        request_count = total_bytes = 0
        for count, size in values:
            request_count += count
            total_bytes += size
        emit("q1", {"log_date": date, "status_code": status,
                    "request_count": request_count, "total_bytes": total_bytes})
