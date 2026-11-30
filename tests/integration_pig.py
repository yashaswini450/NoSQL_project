"""Native Pig + PostgreSQL checks (Linux/WSL): python -m tests.integration_pig [--baselines mapreduce mongodb]

1. Parsing inside Pig matches parser.py field by field, including rejection reasons.
2. Native Pig failures propagate as errors.
3. Runs through the normal controller into PostgreSQL across two files (CRLF first file),
   two batch sizes, repeated hosts across batches, 399/400/599/600 status boundaries,
   zero-error hours and a global top 20 that no single batch could pick. Results must equal
   an independent Python oracle and, with --baselines, the stored runs of other engines.
4. All-malformed input stores empty results; empty input is never a successful run.
"""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import tempfile
import uuid
from unittest.mock import patch

from db.postgres_loader import RelationalResultLoader
from db.verify_runs import compare_runs
from main import run
from parser import MAX_BYTES, parse_line_with_reason
from pipelines.pig_pipeline import PigPipeline
from tests.test_member3 import log
from tests.verify_mongodb_pipeline import EDGE_CASES, reference_queries


def canonical(outcome):
    if outcome.record is None:
        return json.dumps({"valid": False, "reason": outcome.reason}, sort_keys=True)
    return json.dumps({"valid": True, **outcome.record}, sort_keys=True)


def native(document):
    """Pig stages the timestamp as request_time; compare it under the canonical name."""
    if not document["valid"]:
        return json.dumps({"valid": False, "reason": document["reason"]}, sort_keys=True)
    fields = {name: document[name] for name in ("host", "log_date", "log_hour", "http_method", "resource_path",
                                                 "protocol_version", "status_code", "bytes_transferred")}
    return json.dumps({"valid": True, "timestamp": document["request_time"], **fields}, sort_keys=True)


def parser_check():
    cases = [line+"\n" for line in EDGE_CASES]
    cases += [log(size=str(MAX_BYTES)), log(size=str(MAX_BYTES+1)), log(size="0"*80+"12"),
              log(size="-1"), log(size="1e2"), log(size="9"*5000)]
    for year in ("0000", "0001", "0999", "1900", "2000", "9999"):
        cases.append(log().replace("01/Jul/1995", "29/Feb/"+year))
    for offset in ("+2359", "-2360", "+2400", "+0000", "?????"):
        cases.append(log().replace("-0400", offset))
    for character in ("\x00", "\r", "\x80", "\t", "\x7f"):
        cases.append(log(resource="/A"+character+"B"))
    cases += [log().replace("\n", "\r\n"), log().replace("\n", "\r\r\n"),
              log().replace("GET /a HTTP/1.0", "get /A  B?x=%20 http/1.0"), "\n"]
    adapter = PigPipeline()
    try:
        adapter.setup("parser_"+uuid.uuid4().hex)
        expected = [parse_line_with_reason(line) for line in cases]
        bad = adapter.process_batch(1, cases)
        assert bad == sum(outcome.record is None for outcome in expected), bad
        actual = Counter(native(document) for document in adapter.export_parsed())
        assert actual == Counter(canonical(outcome) for outcome in expected), (actual, expected)
        script = adapter.directory/"intentional-failure.pig"
        script.write_text("x = LOAD 'missing' AS (a:chararray);\ny = FOREACH x GENERATE function_that_does_not_exist(a);\n"
                          "STORE y INTO 'never';\n")
        try:
            adapter.runtime.run_script(script, adapter.directory/"intentional-failure.log", adapter.directory)
        except RuntimeError:
            pass
        else:
            raise AssertionError("Native Pig errors must propagate")
        print(f"Pig native parsing: PASS ({len(cases)} records, nine fields and rejection reasons)", flush=True)
    finally:
        adapter.teardown()


def execute(engine, files, batch_size):
    options = argparse.Namespace(pipeline=engine, input=[str(p) for p in files], batch_size=batch_size,
                                 dsn=os.environ.get("POSTGRES_DSN"), dry_run=False)
    return run(options)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--baselines", nargs="*", default=[], choices=["mapreduce", "mongodb", "hive"],
                        help="other engines to run on the same input and compare in PostgreSQL")
    args = parser.parse_args()
    parser_check()
    with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {"PIG_WORK_DIR": str(Path(folder)/"pig workspace")}):
        first, second = Path(folder)/"first.log", Path(folder)/"second.log"
        lines = [log(status=s) for s in (399, 400, 599, 600)]+[log(hour=1), "broken\n"]
        lines += [log(resource=f"/first{i:02d}") for i in range(20) for _ in range(3)]
        lines += [log(resource="/winner", size="7")]*2
        split = len(lines)
        lines += [log(resource=f"/second{i:02d}") for i in range(20) for _ in range(3)]
        lines += [log(resource="/winner", size="7"), log(host="b", resource="/winner", size="9"),
                  log(status=400), log(status=599), log(resource='/quote"and\ttab')]
        first.write_bytes("".join(lines[:split]).replace("\n", "\r\n").encode("ascii"))
        second.write_bytes("".join(lines[split:]).encode("ascii"))
        records = [parse_line_with_reason(line).record for line in lines]
        expected = reference_queries(record for record in records if record is not None)
        # /winner reaches the global top 20 only when both halves are combined.
        assert "/winner" in {row["resource_path"] for row in expected["q2"]}
        for size in (67, 1000):
            pig = execute("pig", [first, second], size)
            assert pig[3] == 1 and pig[4] == expected, (pig[4], expected)
            for engine in args.baselines:
                other = execute(engine, [first, second], size)
                loader = RelationalResultLoader()
                try:
                    assert compare_runs(loader, pig[0], other[0]), f"pig and {engine} differ at B={size}"
                finally:
                    loader.close()
                print(f"Pig == {engine} in PostgreSQL at batch size {size}", flush=True)
        first.write_bytes(b"broken\nalso broken\n")
        output = execute("pig", [first], 10)
        assert output[3] == 2 and output[4] == {"q1": [], "q2": [], "q3": []}
        first.write_bytes(b"")
        try:
            execute("pig", [first], 10)
        except ValueError as error:
            assert "no records" in str(error)
        else:
            raise AssertionError("Empty input must not produce a successful benchmark")
    print("PIG INTEGRATION PASS: native parsing, global queries, SQL storage, batch invariance, "
          "malformed/empty inputs", flush=True)


if __name__ == "__main__":
    main()
