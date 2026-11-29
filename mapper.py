"""Standalone Q1 example using the same parser as the complete Hadoop pipeline."""
import sys
from parser import parse_line_with_reason


for line in sys.stdin:
    outcome = parse_line_with_reason(line)
    if outcome.record is None:
        print("reporter:counter:Records,Malformed,1", file=sys.stderr)
        continue
    record = outcome.record
    key = f"{record['log_date']}|{record['status_code']}"
    print(f"{key}\t1\t{record['bytes_transferred']}")
