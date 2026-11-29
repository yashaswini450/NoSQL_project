"""Hadoop Streaming protocol: JSON key, TAB, JSON value.

JSON escaping preserves spaces, tabs, quotes and separators in resource names.
Hadoop sorts the encoded keys; reducers consume consecutive equal-key groups.
"""
from itertools import groupby
import json
import sys


def encode(value):
    return json.dumps(value, ensure_ascii=True, separators=(",", ":"), allow_nan=False)


def emit(key, value):
    print(encode(key) + "\t" + encode(value))


def records():
    """Read outcomes created by the native Hadoop parsing job."""
    for line in sys.stdin:
        outcome = json.loads(line)
        if outcome["valid"]:
            yield outcome["record"]


def grouped_values():
    """Yield (decoded key, value iterator); keep only one group in flight."""
    rows = (line.rstrip("\n").split("\t", 1) for line in sys.stdin)
    for encoded_key, group in groupby(rows, key=lambda row: row[0]):
        values = (json.loads(value) for _, value in group)
        yield json.loads(encoded_key), values
