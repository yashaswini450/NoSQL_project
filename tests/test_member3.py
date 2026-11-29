"""Contract and shuffle tests. Run: python -m unittest discover -s tests -v."""
import hashlib
import argparse
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from batcher import iter_batches
from parser import MAX_BYTES, parse_line, parse_line_with_reason

ROOT = Path(__file__).resolve().parents[1]
TASK = ROOT / "pipelines/mapreduce_tasks/task_entry.py"


def log(host="a", resource="/a", status=200, size="10", hour=0):
    return f'{host} - - [01/Jul/1995:{hour:02d}:00:00 -0400] "GET {resource} HTTP/1.0" {status} {size}\n'


def task(name, data):
    environment = {**os.environ, "PYTHONPATH": str(ROOT)}
    return subprocess.check_output([sys.executable, str(TASK), name], input=data, text=True, env=environment)


def shuffle(data):
    # Independent test harness only; production shuffle is performed by Hadoop.
    return "".join(sorted(data.splitlines(keepends=True), key=lambda line: line.split("\t", 1)[0].encode()))


def query(name, lines):
    parsed = "".join(json.dumps({"valid": True, "record": parse_line(line)})+"\n" for line in lines)
    if name == "q1":
        output = task("q1-reduce", shuffle(task("q1-map", parsed)))
    else:
        pairs = task(name+"-host-reduce", shuffle(task(name+"-host-map", parsed)))
        second = "resource" if name == "q2" else "hour"
        output = task(name+"-"+second+"-reduce", shuffle(task(name+"-"+second+"-map", pairs)))
    return [json.loads(line.split("\t", 1)[1]) for line in output.splitlines()]


class ParserTests(unittest.TestCase):
    def test_missing_bytes_and_protocol(self):
        row = parse_line('a - - [01/Jul/1995:00:00:00 -0400] "get /A  B?x=%20" 200\n')
        self.assertEqual(row["bytes_transferred"], 0)
        self.assertIsNone(row["protocol_version"])
        self.assertEqual(row["resource_path"], "/A  B?x=%20")
        self.assertEqual(row["http_method"], "GET")

    def test_bytes_boundaries(self):
        for text in ("-", "0", "0000000000000000000000000", str(MAX_BYTES)):
            self.assertIsNotNone(parse_line(log(size=text)), text)
        for text in ("-1", "1.0", "1e3", str(MAX_BYTES+1), "9"*5000):
            self.assertEqual(parse_line_with_reason(log(size=text)).reason, "invalid_bytes")

    def test_calendar_offset_and_controls(self):
        for stamp in ("31/Feb/1995:00:00:00 -0400", "01/Jul/1995:24:00:00 -0400",
                      "01/Jul/1995:00:00:60 -0400", "01/Jul/1995:00:00:00 +2460"):
            self.assertEqual(parse_line_with_reason(log().replace("01/Jul/1995:00:00:00 -0400", stamp)).reason,
                             "invalid_timestamp")
        for character in ("\x00", "\r", "\x80"):
            self.assertIsNone(parse_line(log(resource="/a"+character)))
        self.assertIsNotNone(parse_line(log().replace("\n", "\r\n")))


class BatchTests(unittest.TestCase):
    def test_file_boundaries_tail_hash_and_cr(self):
        with tempfile.TemporaryDirectory() as folder:
            first, second = Path(folder)/"one", Path(folder)/"two"
            first.write_bytes(b"a\r\nb\rc")
            second.write_bytes(b"d\ne\n")
            manifest = []
            batches = list(iter_batches([first, second], 3, manifest))
            self.assertEqual([b.size for b in batches], [3, 1])
            self.assertEqual(batches[0].lines, ["a\r\n", "b\rc", "d\n"])
            self.assertEqual(manifest[0]["sha256"], hashlib.sha256(first.read_bytes()).hexdigest())
            first.write_bytes(b"")
            self.assertEqual(list(iter_batches([first], 2)), [])
            self.assertEqual([b.size for b in iter_batches([second], 1)], [1, 1])


class QueryTests(unittest.TestCase):
    def test_standalone_q1_example_uses_shared_rules(self):
        lines = log(size="-") + log(size="20") + log().replace("01/Jul", "32/Jul")
        mapped = subprocess.run([sys.executable, str(ROOT/"mapper.py")], input=lines,
                                text=True, capture_output=True, check=True)
        self.assertIn("reporter:counter:Records,Malformed,1", mapped.stderr)
        reduced = subprocess.check_output([sys.executable, str(ROOT/"reducer.py")],
                                          input=shuffle(mapped.stdout), text=True)
        self.assertEqual(reduced, "1995-07-01\t200\t2\t20\n")

    def test_q1_and_q3_hand_calculated(self):
        lines = [log(status=399), log(status=400), log(status=599), log(host="b", status=600), log(hour=1)]
        self.assertEqual(sum(row["request_count"] for row in query("q1", lines)), 5)
        self.assertEqual(query("q3", lines), [
            {"log_date": "1995-07-01", "log_hour": 0, "total_request_count": 4,
             "error_request_count": 2, "error_rate": 0.5, "distinct_error_hosts": 1},
            {"log_date": "1995-07-01", "log_hour": 1, "total_request_count": 1,
             "error_request_count": 0, "error_rate": 0.0, "distinct_error_hosts": 0}])

    def test_q2_global_winner_repeated_host_and_ties(self):
        # /winner is below 20 local leaders in each half, but first globally.
        first = [log(resource=f"/first{i:02d}") for i in range(20) for _ in range(3)]
        second = [log(resource=f"/second{i:02d}") for i in range(20) for _ in range(3)]
        first += [log(resource="/winner", size="7")]*2
        second += [log(resource="/winner", size="7"), log(host="b", resource="/winner", size="9")]
        rows = query("q2", first+second)
        self.assertEqual(rows[0], {"resource_path": "/winner", "request_count": 4,
                                  "total_bytes": 30, "distinct_host_count": 2})
        self.assertEqual(len(rows), 20)
        self.assertEqual([row["resource_path"] for row in rows[1:]], [f"/first{i:02d}" for i in range(19)])


class FailureTests(unittest.TestCase):
    def test_postgres_failure_does_not_fall_back(self):
        from db.postgres_loader import RelationalResultLoader
        with patch("db.postgres_loader.HAS_PSYCOPG2", True), patch(
                "db.postgres_loader.psycopg2.connect", side_effect=RuntimeError("connection refused")):
            with self.assertRaisesRegex(RuntimeError, "connection refused"):
                RelationalResultLoader()

    def test_native_failure_saves_no_successful_run(self):
        from db.postgres_loader import RelationalResultLoader
        from main import run
        from pipelines.base import BaseETLPipeline
        import sqlite3

        class FailedEngine(BaseETLPipeline):
            closed = False

            def process_batch(self, batch_id, raw_lines):
                raise RuntimeError("Hadoop task failed")

            def finalize(self):
                raise AssertionError("Must not finalize a failed batch")

            def teardown(self):
                self.closed = True

        with tempfile.TemporaryDirectory() as folder:
            source, database = Path(folder)/"input", Path(folder)/"test.db"
            source.write_text(log())
            loader = RelationalResultLoader(sqlite_path=str(database), prefer_sqlite=True)
            engine = FailedEngine()
            args = argparse.Namespace(pipeline="mapreduce", batch_size=1, input=[str(source)], dry_run=False)
            with self.assertRaisesRegex(RuntimeError, "Hadoop task failed"):
                run(args, pipeline=engine, loader=loader)
            self.assertTrue(engine.closed)
            with sqlite3.connect(database) as connection:
                self.assertEqual(connection.execute("SELECT COUNT(*) FROM etl_run_metadata").fetchone()[0], 0)

    def test_hadoop_nonzero_exit_is_fatal(self):
        from pipelines.hadoop_runner import HadoopRunner
        with tempfile.TemporaryDirectory() as folder:
            runner = HadoopRunner.__new__(HadoopRunner)
            runner.directory, runner.jobs = Path(folder), []
            runner.classpath = "unused"
            for executable in ("/bin/false", "/bin/true"):
                runner.java = executable
                with self.subTest(executable=executable):
                    with self.assertRaisesRegex(RuntimeError, "Hadoop job failed"):
                        runner.run("injected-failure", [Path(folder)/"input"], "python task_entry.py parse")

    def test_loader_rejects_invalid_batch_metadata(self):
        from db.postgres_loader import RelationalResultLoader
        with tempfile.TemporaryDirectory() as folder:
            loader = RelationalResultLoader(sqlite_path=str(Path(folder)/"test.db"), prefer_sqlite=True)
            try:
                loader.init_schema()
                arguments = dict(run_id="invalid", pipeline_name="mapreduce", executed_at="2026-11-29",
                    batch_size=10, num_batches=2, total_records=10, malformed_record_count=0,
                    results={"q1": [], "q2": [], "q3": []},
                    config={"result_scope": "FINAL", "result_batch_id": 2, "sources": []})
                for batches in (
                    [{"batch_id": 1, "batch_size": 5, "malformed_count": 0},
                     {"batch_id": 2, "batch_size": 5, "malformed_count": 0}],
                    [{"batch_id": 1, "batch_size": 10, "malformed_count": 0},
                     {"batch_id": 3, "batch_size": 1, "malformed_count": 0}],
                    [{"batch_id": 1, "batch_size": 10, "malformed_count": 11},
                     {"batch_id": 2, "batch_size": 1, "malformed_count": 0}],
                ):
                    with self.subTest(batches=batches):
                        with self.assertRaises(ValueError):
                            loader.write_run(batch_meta=batches, **arguments)
                self.assertEqual(loader.conn.execute("SELECT COUNT(*) FROM etl_run_metadata").fetchone()[0], 0)
            finally:
                loader.close()


class ReportingTests(unittest.TestCase):
    def test_final_scope_and_unrounded_rate(self):
        from db.postgres_loader import RelationalResultLoader
        from reporter import display_run_report
        with tempfile.TemporaryDirectory() as folder:
            loader = RelationalResultLoader(sqlite_path=str(Path(folder)/"test.db"), prefer_sqlite=True)
            try:
                loader.init_schema()
                results = {
                    "q1": [{"log_date": "1995-07-01", "status_code": 200, "request_count": 2, "total_bytes": 20},
                           {"log_date": "1995-07-01", "status_code": 404, "request_count": 1, "total_bytes": 10}],
                    "q2": [{"resource_path": "/unique-resource", "request_count": 3, "total_bytes": 30, "distinct_host_count": 1}],
                    "q3": [{"log_date": "1995-07-01", "log_hour": 0, "error_request_count": 1,
                            "total_request_count": 3, "error_rate": 1/3, "distinct_error_hosts": 1}]}
                loader.write_run(run_id="scope", pipeline_name="mapreduce", executed_at="2026-11-29T00:00:00+05:30",
                    batch_size=2, num_batches=2, total_records=3, malformed_record_count=0,
                    batch_meta=[{"batch_id": i, "batch_size": size, "malformed_count": 0, "runtime_seconds": .1}
                                for i, size in ((1, 2), (2, 1))], results=results,
                    config={"sources": [{"name": "fixture"}], "result_scope": "FINAL", "result_batch_id": 2})
                loader.save_runtime("scope", .5)
                loader.commit()
                stored = loader.conn.execute("SELECT error_rate FROM q3_hourly_error_analysis").fetchone()[0]
                self.assertAlmostEqual(stored, 1/3, places=12)
                for selection in (0, 2):
                    output = io.StringIO()
                    with redirect_stdout(output):
                        display_run_report(loader, run_id="scope", batch_id=selection)
                    self.assertIn("/unique-resource", output.getvalue())
                    self.assertIn("FINAL across batches 1..2", output.getvalue())
                with self.assertRaisesRegex(ValueError, "per-batch"):
                    display_run_report(loader, run_id="scope", batch_id=1)
            finally:
                loader.close()


if __name__ == "__main__":
    unittest.main()
