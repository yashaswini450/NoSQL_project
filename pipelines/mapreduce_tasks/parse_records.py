"""Map-only task: raw NASA line -> valid record or malformed outcome."""
import sys
from parser import parse_line_with_reason
from streaming_io import encode


def run(batch_id):
    for raw in sys.stdin.buffer:
        outcome = parse_line_with_reason(raw.decode("latin-1"))
        if outcome.record is None:
            print("reporter:counter:Records,Malformed,1", file=sys.stderr)
            result = {"batch_id": batch_id, "valid": False, "reason": outcome.reason}
        else:
            result = {"batch_id": batch_id, "valid": True, "record": outcome.record}
        print(encode(result))
