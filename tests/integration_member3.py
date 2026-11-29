"""Opt-in integration checks against Hadoop, MongoDB and PostgreSQL in the environment.

Run from the repository root: python -m tests.integration_member3
"""
import argparse
import json
import os
from pathlib import Path
import tempfile
import uuid
from unittest.mock import patch

from db.postgres_loader import RelationalResultLoader
from db.verify_runs import compare_runs, run_metadata
from main import load_pipeline, run
from parser import MAX_BYTES, parse_line_with_reason
from pipelines.mapreduce_pipeline import MapReducePipeline
from pipelines.mongodb_pipeline import MongoDBPipeline
from tests.test_member3 import log
from tests.verify_mongodb_pipeline import EDGE_CASES, reference_queries


def parser_equivalence():
    cases = [line+"\n" for line in EDGE_CASES]
    cases += [log(size=str(MAX_BYTES)), log(size=str(MAX_BYTES+1)), log(size="0"*80+"12"),
              log(size="-1"), log(size="1e2"), log(size="9"*5000)]
    for year in ("0000", "0001", "0999", "1900", "2000", "9999"):
        cases += [log().replace("01/Jul/1995", "29/Feb/"+year)]
    for offset in ("+2359", "-2360", "+2400", "+0000", "?????"):
        cases += [log().replace("-0400", offset)]
    for character in ("\x00", "\r", "\x80", "\t", "\x7f"):
        cases += [log(resource="/A"+character+"B")]
    cases += [log().replace("\n", "\r\n"), log().replace("\n", "\r\r\n"),
              log().replace("GET /a HTTP/1.0", "get /A  B?x=%20 http/1.0")]
    pipe = MongoDBPipeline()
    try:
        pipe.setup("contract_"+uuid.uuid4().hex)
        pipe.process_batch(1, cases)
        docs = list(pipe.db[pipe.PARSED].find().sort("line_no", 1))
        assert len(docs) == len(cases)
        for line, doc in zip(cases, docs):
            expected = parse_line_with_reason(line)
            if expected.record is None:
                assert not doc["valid"] and doc["reason"] == expected.reason, (line, doc, expected)
            else:
                assert doc["valid"], (line, doc)
                assert {key: doc[key] for key in expected.record} == expected.record, (line, doc, expected)
        print(f"Native Mongo parser: PASS ({len(cases)} field/reason checks)", flush=True)
    finally:
        if pipe.db is not None:
            pipe.db.drop_collection(pipe.STAGING)
            pipe.db.drop_collection(pipe.PARSED)
        pipe.teardown()
    hadoop = MapReducePipeline()
    try:
        hadoop.setup("contract_"+uuid.uuid4().hex)
        hadoop.process_batch(1, cases)
        outcomes = list(hadoop._outcomes(hadoop.parsed_batches[0]))
        assert len(outcomes) == len(cases)
        for line, outcome in zip(cases, outcomes):
            expected = parse_line_with_reason(line)
            if expected.record is None:
                assert not outcome["valid"] and outcome["reason"] == expected.reason, (line, outcome, expected)
            else:
                assert outcome["valid"] and outcome["record"] == expected.record, (line, outcome, expected)
        print(f"Native Hadoop parser: PASS ({len(cases)} field/reason checks)", flush=True)
    finally:
        hadoop.teardown()


def execute(engine, files, batch_size):
    args = argparse.Namespace(pipeline=engine, input=[str(p) for p in files], batch_size=batch_size,
                              dsn=os.environ.get("POSTGRES_DSN"), dry_run=False)
    adapter = load_pipeline(engine)
    output = run(args, pipeline=adapter)
    for action in (adapter.finalize, lambda: adapter.process_batch(adapter._next_batch_id, ["raw\n"])):
        try:
            action()
        except ValueError:
            pass
        else:
            raise AssertionError("A finalized adapter must reject more work")
    return output


def sql_integrity_checks():
    """A duplicate native result must abort the SQL transaction, never be ignored."""
    import psycopg2
    loader = RelationalResultLoader()
    run_id = "duplicate_test_"+uuid.uuid4().hex
    try:
        loader.init_schema()
        loader.save_run_metadata(run_id, "mapreduce", "fixture", 1, 1, 1, 1, 0, 0)
        duplicate = ("1995-07-01", 200, 1, 10)
        try:
            loader.save_q1_results(run_id, "mapreduce", 1, [duplicate, duplicate])
        except psycopg2.errors.UniqueViolation:
            loader.conn.rollback()
        else:
            raise AssertionError("Duplicate query rows must fail")
        cursor = loader.conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM etl_run_metadata WHERE run_id=%s", (run_id,))
        assert cursor.fetchone()[0] == 0
        print("PostgreSQL duplicate rejection and rollback: PASS", flush=True)
    finally:
        loader.conn.rollback()
        loader.close()


def main():
    parser_equivalence()
    with tempfile.TemporaryDirectory() as folder, patch.dict(
            os.environ, {"MAPREDUCE_WORK_DIR": str(Path(folder)/"hadoop workspace")}):
        first, second = Path(folder)/"first.log", Path(folder)/"second.log"
        lines = [log(status=s) for s in (399, 400, 599, 600)] + [log(hour=1), "broken\n"]
        lines += [log(resource=f"/first{i:02d}") for i in range(20) for _ in range(3)]
        lines += [log(resource="/winner", size="7")]*2
        split = len(lines)
        lines += [log(resource=f"/second{i:02d}") for i in range(20) for _ in range(3)]
        lines += [log(resource="/winner", size="7"), log(host="b", resource="/winner", size="9")]
        # Different files and CRLF must not affect either engine's logical records.
        first.write_bytes("".join(lines[:split]).replace("\n", "\r\n").encode("ascii"))
        second.write_bytes("".join(lines[split:]).encode("ascii"))
        parsed = [parse_line_with_reason(line).record for line in lines]
        expected = reference_queries(record for record in parsed if record is not None)
        previous = None
        for batch_size in (67, 1000):
            outputs = [execute(engine, [first, second], batch_size) for engine in ("mapreduce", "mongodb")]
            for output in outputs:
                assert output[3] == 1
                assert output[4] == expected
                if previous is not None:
                    assert output[4] == previous
                previous = output[4]
            loader = RelationalResultLoader()
            try:
                assert compare_runs(loader, outputs[0][0], outputs[1][0])
                metadata = run_metadata(loader, outputs[0][0])
                assert metadata["config"]["result_batch_id"] == outputs[0][2].num_batches
            finally:
                loader.close()
        first.write_bytes(b"bad\nalso bad\n")
        output = execute("mapreduce", [first], 10)
        assert output[3] == 2 and output[4] == {"q1": [], "q2": [], "q3": []}
        first.write_bytes(b"")
        try:
            execute("mongodb", [first], 10)
        except ValueError as error:
            assert "no records" in str(error)
        else:
            raise AssertionError("Empty input must not create a successful benchmark")
    sql_integrity_checks()
    print("INTEGRATION PASS: native queries, SQL equivalence, batch invariance, all malformed and empty input", flush=True)


if __name__ == "__main__":
    main()
