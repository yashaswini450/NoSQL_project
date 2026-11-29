"""Native Hive/Tez + PostgreSQL checks: python -m tests.integration_hive."""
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
from pipelines.hive_pipeline import HivePipeline
from tests.test_member3 import log
from tests.verify_mongodb_pipeline import EDGE_CASES, reference_queries


def canonical(outcome):
    if outcome.record is None:
        return json.dumps({"valid": False, "reason": outcome.reason}, sort_keys=True)
    return json.dumps({"valid": True, **outcome.record}, sort_keys=True)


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
              log().replace("GET /a HTTP/1.0", "get /A  B?x=%20 http/1.0")]
    adapter = HivePipeline()
    try:
        adapter.setup("parser_"+uuid.uuid4().hex)
        expected = [parse_line_with_reason(line) for line in cases]
        bad = adapter.process_batch(1, cases)
        assert bad == sum(outcome.record is None for outcome in expected)
        documents = adapter.export_parsed()
        actual = []
        for document in documents:
            if document["valid"]:
                values = {field: document.get(field) for field in next(o.record for o in expected if o.record)}
                actual.append(json.dumps({"valid": True, **values}, sort_keys=True))
            else:
                actual.append(json.dumps({"valid": False, "reason": document["reason"]}, sort_keys=True))
        assert Counter(actual) == Counter(canonical(outcome) for outcome in expected)
        try:
            adapter._sql("intentional-failure", "SELECT function_that_does_not_exist(raw) FROM raw_logs;")
        except RuntimeError:
            pass
        else:
            raise AssertionError("Native Hive SQL errors must propagate")
        print(f"Hive native parsing: PASS ({len(cases)} records, nine fields and rejection reasons)", flush=True)
    finally:
        adapter.teardown()


def execute(engine, files, batch_size):
    options = argparse.Namespace(pipeline=engine, input=[str(p) for p in files], batch_size=batch_size,
                                 dsn=os.environ.get("POSTGRES_DSN"), dry_run=False)
    return run(options)


def main():
    parser_check()
    with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {"HIVE_WORK_DIR": str(Path(folder)/"hive workspace")}):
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
        for size in (67, 1000):
            hive = execute("hive", [first, second], size)
            assert hive[3] == 1 and hive[4] == expected, (hive[4], expected)
            mongo = execute("mongodb", [first, second], size)
            loader = RelationalResultLoader()
            try:
                assert compare_runs(loader, hive[0], mongo[0])
            finally:
                loader.close()
        first.write_bytes(b"broken\nalso broken\n")
        output = execute("hive", [first], 10)
        assert output[3] == 2 and output[4] == {"q1": [], "q2": [], "q3": []}
        first.write_bytes(b"")
        try:
            execute("hive", [first], 10)
        except ValueError as error:
            assert "no records" in str(error)
        else:
            raise AssertionError("Empty input must not produce a successful benchmark")
    print("HIVE INTEGRATION PASS: global queries, SQL equivalence, batch invariance, malformed/empty inputs", flush=True)


if __name__ == "__main__":
    main()
