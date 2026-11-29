"""Check adapter, controller and SQL boundaries independently of any native engine."""
import argparse
from contextlib import redirect_stdout
from copy import deepcopy
from datetime import date
from decimal import Decimal
import io
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from db.postgres_loader import RelationalResultLoader
from db.verify_runs import compare_runs
from main import run
from pipelines.base import BaseETLPipeline
from pipelines.contracts import validate_results

ROOT = Path(__file__).resolve().parents[1]


def expected_results():
    return {
        "q1": [{"log_date": "1995-07-01", "status_code": 200, "request_count": 2, "total_bytes": 20},
               {"log_date": "1995-07-01", "status_code": 404, "request_count": 1, "total_bytes": 10}],
        "q2": [{"resource_path": "/a", "request_count": 3, "total_bytes": 30, "distinct_host_count": 2}],
        "q3": [{"log_date": "1995-07-01", "log_hour": 0, "error_request_count": 1,
                "total_request_count": 3, "error_rate": 1/3, "distinct_error_hosts": 1}],
    }


class ResultContractTests(unittest.TestCase):
    def test_native_and_sql_value_types(self):
        results = expected_results()
        validate_results(results, 3)
        for row in results["q1"]+results["q3"]:
            row["log_date"] = date(1995, 7, 1)
        results["q3"][0]["error_rate"] = Decimal("0.333333333333")
        validate_results(results, 3)
        validate_results({"q1": [], "q2": [], "q3": []}, 0)

    def test_invalid_native_outputs_are_rejected(self):
        changes = [
            ("q1", "status_code", 1000), ("q1", "request_count", True),
            ("q1", "request_count", 1), ("q1", "total_bytes", -1),
            ("q1", "log_date", "1995-02-31"), ("q2", "distinct_host_count", 4),
            ("q2", "resource_path", ""), ("q2", "resource_path", ["/a"]),
            ("q3", "log_hour", 24), ("q3", "error_rate", float("nan")),
            ("q3", "error_rate", .5), ("q3", "error_rate", "0.333333"),
            ("q3", "error_request_count", 4), ("q3", "distinct_error_hosts", 0),
            ("q3", "total_request_count", 2),
        ]
        for query, field, value in changes:
            with self.subTest(query=query, field=field, value=value):
                results = expected_results()
                results[query][0][field] = value
                with self.assertRaises(ValueError):
                    validate_results(results, 3)

    def test_missing_queries_duplicates_and_error_conservation(self):
        for query in ("q1", "q2", "q3"):
            results = expected_results()
            del results[query]
            with self.assertRaises(ValueError):
                validate_results(results, 3)
            results = expected_results()
            results[query].append(deepcopy(results[query][0]))
            with self.assertRaisesRegex(ValueError, "Duplicate"):
                validate_results(results, 3)
        results = expected_results()
        results["q1"][1]["status_code"] = 304
        with self.assertRaisesRegex(ValueError, "error counts disagree"):
            validate_results(results, 3)

    def test_rate_tolerance_cannot_allow_negative_rates(self):
        results = expected_results()
        results["q1"][1]["status_code"] = 304
        results["q3"][0].update(error_request_count=0, distinct_error_hosts=0, error_rate=-1e-10)
        with self.assertRaisesRegex(ValueError, "error_rate"):
            validate_results(results, 3)


class AdapterTests(unittest.TestCase):
    def test_verification_cli_rejects_incomplete_experiments(self):
        for arguments in (("--runs", "only_one"), ("--input", "raw.log"),
                          ("--input", "raw.log", "--batch-size", "10", "--pipelines", "mapreduce", "mapreduce")):
            completed = subprocess.run([sys.executable, str(ROOT/"verify_equivalence.py"), *arguments],
                                       capture_output=True, text=True)
            self.assertEqual(completed.returncode, 2, completed.stderr)
            self.assertIn("error:", completed.stderr)

    def test_future_adapter_can_use_controller_and_sink_unchanged(self):
        class ContractEngine(BaseETLPipeline):
            # Interface test double only; this is not a Pig implementation.
            name = "pig"
            closed = False

            def process_batch(self, batch_id, raw_lines):
                self.check_batch(batch_id, raw_lines)
                self._next_batch_id += 1
                return 0

            def finalize(self):
                return expected_results()

            def teardown(self):
                self.closed = True

        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder)/"raw.log"
            source.write_bytes(b"raw1\nraw2\nraw3\n")
            loader = RelationalResultLoader(sqlite_path=str(Path(folder)/"test.db"), prefer_sqlite=True)
            engine = ContractEngine()
            options = argparse.Namespace(pipeline="pig", input=[str(source)], batch_size=2, dry_run=False)
            with redirect_stdout(io.StringIO()):
                output = run(options, pipeline=engine, loader=loader)
            self.assertEqual(output[2].sizes, [2, 1])
            self.assertEqual(output[4], expected_results())
            self.assertTrue(engine.closed)

    def test_direct_adapter_calls_reject_unsafe_ids_and_empty_batches(self):
        from pipelines.mapreduce_pipeline import MapReducePipeline
        engine = MapReducePipeline()
        with self.assertRaises(ValueError):
            engine.setup("../../another_run")
        BaseETLPipeline.setup(engine, "test_run")
        for batch_id, lines in ((0, ["raw"]), (2, ["raw"]), (1, [])):
            with self.assertRaises(ValueError):
                engine.check_batch(batch_id, lines)
        engine.check_batch(1, ["raw"])
        engine._finalized = True
        with self.assertRaises(ValueError):
            engine.check_batch(1, ["raw"])


class StoredComparisonTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.loader = RelationalResultLoader(sqlite_path=str(Path(self.folder.name)/"test.db"), prefer_sqlite=True)
        self.loader.init_schema()
        for run_id, pipeline in (("one", "mapreduce"), ("two", "mongodb")):
            self.loader.write_run(run_id=run_id, pipeline_name=pipeline, executed_at="2026-11-29",
                batch_size=2, num_batches=2, total_records=4, malformed_record_count=1,
                batch_meta=[{"batch_id": 1, "batch_size": 2, "malformed_count": 1, "runtime_seconds": .1},
                            {"batch_id": 2, "batch_size": 2, "malformed_count": 0, "runtime_seconds": .1}],
                results=expected_results(), config={"result_scope": "FINAL", "result_batch_id": 2,
                    "parser_version": "test-contract", "sources": [{"name": "raw", "sha256": "abc"}]})
            self.loader.save_runtime(run_id, .2)
        self.loader.commit()

    def tearDown(self):
        self.loader.close()
        self.folder.cleanup()

    def test_complete_runs_compare(self):
        self.assertTrue(compare_runs(self.loader, "one", "two"))

    def test_identical_corrupt_outputs_do_not_pass(self):
        self.loader.conn.execute("UPDATE q1_daily_traffic_summary SET request_count=1 WHERE status_code=200")
        self.assertFalse(compare_runs(self.loader, "one", "two"))

    def test_equal_run_totals_cannot_hide_different_batch_accounting(self):
        self.loader.conn.execute("UPDATE etl_batch_metadata SET valid_records=3-valid_records, "
                                 "malformed_records=1-malformed_records WHERE run_id='two'")
        with self.assertRaisesRegex(ValueError, "Per-batch"):
            compare_runs(self.loader, "one", "two")


if __name__ == "__main__":
    unittest.main()
