"""Q2: globally deduplicate resource/host pairs, then rank complete resource totals."""
from streaming_io import emit, grouped_values, records
import json
import sys


def host_mapper():
    for record in records():
        emit([record["resource_path"], record["host"]], [1, record["bytes_transferred"]])


def host_reducer():
    """One output per resource/host pair, across ALL parsed batches."""
    for (resource, host), values in grouped_values():
        request_count = total_bytes = 0
        for count, size in values:
            request_count += count
            total_bytes += size
        emit([resource, host], [request_count, total_bytes])


def resource_mapper():
    """Each globally unique resource/host pair contributes exactly one host."""
    for line in sys.stdin:
        key, value = line.rstrip("\n").split("\t", 1)
        resource, host = json.loads(key)
        request_count, total_bytes = json.loads(value)
        emit([resource], [request_count, total_bytes, 1])


def resource_reducer():
    """One final reducer sees every resource; retain at most 20 candidates."""
    top_resources = []
    for (resource,), values in grouped_values():
        request_count = total_bytes = distinct_hosts = 0
        for count, size, host_count in values:
            request_count += count
            total_bytes += size
            distinct_hosts += host_count
        top_resources.append({"resource_path": resource, "request_count": request_count,
                              "total_bytes": total_bytes, "distinct_host_count": distinct_hosts})
        top_resources.sort(key=lambda row: (-row["request_count"], row["resource_path"]))
        del top_resources[20:]
    for row in top_resources:
        emit("q2", row)
