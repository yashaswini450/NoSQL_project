"""MongoDB backend regression tests (Member 2). Needs a running mongod; skipped otherwise.

  MONGO_URI=mongodb://127.0.0.1:27017 python -m unittest -v tests.test_mongodb_pipeline

Every test uses the throwaway database MONGO_TEST_DB (default nasa_etl_test), which is
dropped at the end, so project data is never touched.
"""
import argparse
from contextlib import redirect_stdout
import io
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import uuid

from main import run
from parser import MAX_BYTES, parse_line_with_reason
from pipelines.contracts import validate_results
from tests.test_member3 import log
from tests.verify_mongodb_pipeline import EDGE_CASES, FIELDS, reference_queries

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://127.0.0.1:27017")
TEST_DB = os.environ.get("MONGO_TEST_DB", "nasa_etl_test")

try:
    from pymongo import MongoClient
    MongoClient(MONGO_URI, serverSelectionTimeoutMS=2000).admin.command("ping")
    MONGO_ERROR = None
except Exception as error:  # driver missing or server unreachable
    MONGO_ERROR = str(error)

from pipelines.mongodb_pipeline import MongoDBPipeline  # noqa: E402


def contract_cases():
    """Edge cases for the nasa-log-v2 contract: every malformed reason and boundary."""
    cases = [line + "\n" for line in EDGE_CASES]
    cases += [log(size=str(MAX_BYTES)), log(size=str(MAX_BYTES + 1)), log(size="0" * 80 + "12"),
              log(size="-1"), log(size="1e2"), log(size="-"), log().replace(" 10\n", "\n")]
    for year in ("0000", "0001", "1900", "2000", "9999"):
        cases.append(log().replace("01/Jul/1995", "29/Feb/" + year))
    for offset in ("+2359", "-2360", "+2400", "+0000", "?????"):
        cases.append(log().replace("-0400", offset))
    for character in ("\x00", "\r", "\x80", "\t", "\x7f"):
        cases.append(log(resource="/A" + character + "B"))
    cases += [log().replace("\n", "\r\n"), log().replace("\n", "\r\r\n"), log().rstrip("\n"),
              log().replace("GET /a HTTP/1.0", "get /A  B?x=%20 http/1.0"),
              log().replace("GET /a HTTP/1.0", "GET /a"), log().replace("GET /a HTTP/1.0", "")]
    return cases


@unittest.skipIf(MONGO_ERROR, f"MongoDB unavailable: {MONGO_ERROR}")
class MongoTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.environment = patch.dict(os.environ, {"MONGO_URI": MONGO_URI, "MONGO_DB": TEST_DB})
        cls.environment.start()

    @classmethod
    def tearDownClass(cls):
        MongoClient(MONGO_URI).drop_database(TEST_DB)
        cls.environment.stop()

    def new_pipeline(self):
        pipe = MongoDBPipeline()
        pipe.setup("test_" + uuid.uuid4().hex)
        self.addCleanup(pipe.teardown)
        return pipe

    def run_controller(self, texts, batch_size):
        """Write raw files and run the real controller (no SQL) with this backend."""
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        paths = []
        for index, text in enumerate(texts):
            path = Path(folder.name) / f"part{index}.log"
            path.write_bytes(text.encode("latin-1"))
            paths.append(str(path))
        options = argparse.Namespace(pipeline="mongodb", input=paths, batch_size=batch_size, dry_run=True)
        pipe = MongoDBPipeline()
        with redirect_stdout(io.StringIO()):
            run_id, _, stats, malformed, results = run(options, pipeline=pipe)
        return pipe, stats, malformed, results


class NativeParsingTests(MongoTestCase):
    def test_fields_and_reasons_match_canonical_parser(self):
        cases = contract_cases()
        pipe = self.new_pipeline()
        bad = pipe.process_batch(1, cases)
        docs = list(pipe.db[pipe.PARSED].find().sort("line_no", 1))
        self.assertEqual(len(docs), len(cases))
        expected_bad = 0
        for line, doc in zip(cases, docs):
            expected = parse_line_with_reason(line)
            with self.subTest(line=line):
                if expected.record is None:
                    expected_bad += 1
                    self.assertFalse(doc["valid"])
                    self.assertEqual(doc["reason"], expected.reason)
                    self.assertEqual(doc["raw"], line)  # malformed lines keep their raw text
                else:
                    self.assertTrue(doc["valid"])
                    self.assertEqual({f: doc[f] for f in FIELDS}, expected.record)
        self.assertEqual(bad, expected_bad)
        meta = pipe.batch_metadata[1]
        self.assertEqual((meta["input"], meta["valid"], meta["malformed"]),
                         (len(cases), len(cases) - expected_bad, expected_bad))
        reasons = {}
        for line in cases:
            reason = parse_line_with_reason(line).reason
            if reason:
                reasons[reason] = reasons.get(reason, 0) + 1
        self.assertEqual(meta["malformed_reasons"], dict(sorted(reasons.items())))
        self.assertEqual(set(reasons), {"invalid_envelope", "invalid_timestamp", "invalid_request", "invalid_bytes"})

    def test_missing_or_dash_bytes_are_zero_and_missing_protocol_is_null(self):
        pipe = self.new_pipeline()
        lines = [log(size="-"), log().replace(" 10\n", "\n"), log().replace("GET /a HTTP/1.0", "GET /a")]
        self.assertEqual(pipe.process_batch(1, lines), 0)
        docs = list(pipe.db[pipe.PARSED].find().sort("line_no", 1))
        self.assertEqual([d["bytes_transferred"] for d in docs], [0, 0, 10])
        self.assertIsNone(docs[2]["protocol_version"])


class QuerySemanticsTests(MongoTestCase):
    def test_hosts_repeated_across_batches_and_files_count_once(self):
        lines = [log(host="A", resource="/x", status=404), log(host="B", resource="/y"),
                 log(host="A", resource="/x", status=404), log(host="A", resource="/x", status=500)]
        pipe, stats, malformed, results = self.run_controller(["".join(lines[:2]), "".join(lines[2:])], 1)
        self.assertEqual(stats.sizes, [1, 1, 1, 1])
        q2 = {row["resource_path"]: row for row in results["q2"]}
        self.assertEqual(q2["/x"]["request_count"], 3)
        self.assertEqual(q2["/x"]["distinct_host_count"], 1)
        self.assertEqual(results["q3"][0]["distinct_error_hosts"], 1)
        self.assertEqual(results["q3"][0]["error_request_count"], 3)

    def test_global_top20_not_per_batch_top20(self):
        # In each batch /late has 1 request and 21 other paths have 2, so a per-batch
        # top 20 would drop it everywhere; across the 3 batches it has 3 and wins.
        batches = ["".join(log(resource=f"/b{b}r{i:02d}") * 2 for i in range(21))
                   + log(host=f"h{b}", resource="/late") for b in range(3)]
        pipe, stats, malformed, results = self.run_controller(["".join(batches)], 43)
        self.assertEqual(stats.sizes, [43, 43, 43])
        self.assertEqual(results["q2"][0], {"resource_path": "/late", "request_count": 3,
                                            "total_bytes": 30, "distinct_host_count": 3})
        self.assertEqual(len(results["q2"]), 20)
        # 63 paths tie at 2 requests: ties are broken by resource_path ascending
        self.assertEqual([row["resource_path"] for row in results["q2"][1:]], [f"/b0r{i:02d}" for i in range(19)])

    def test_error_range_is_inclusive_and_zero_error_hours_are_kept(self):
        lines = [log(status=s) for s in (399, 400, 599, 600)] + [log(hour=7, status=200)]
        pipe, stats, malformed, results = self.run_controller(["".join(lines)], 2)
        q3 = {row["log_hour"]: row for row in results["q3"]}
        self.assertEqual((q3[0]["error_request_count"], q3[0]["total_request_count"]), (2, 4))
        self.assertEqual(q3[0]["error_rate"], 0.5)
        self.assertEqual((q3[7]["error_request_count"], q3[7]["error_rate"], q3[7]["distinct_error_hosts"]), (0, 0.0, 0))

    def test_partial_final_batch_and_reference_equality(self):
        # The 2^63-1 byte line parses (checked above) but would overflow any byte total.
        # In a file only the last line may lack "\n", so every case here gets one.
        cases = [line if line.endswith("\n") else line + "\n"
                 for line in contract_cases() if str(MAX_BYTES) not in line]
        texts = ["".join(cases[:9]), "".join(cases[9:])]
        for batch_size in (1, 7, len(cases), 1000):
            with self.subTest(batch_size=batch_size):
                pipe, stats, malformed, results = self.run_controller(texts, batch_size)
                parsed = [parse_line_with_reason(line) for line in cases]
                self.assertEqual(malformed, sum(p.record is None for p in parsed))
                self.assertEqual(stats.total_records, len(cases))
                self.assertEqual(stats.sizes[:-1], [batch_size] * (len(stats.sizes) - 1))
                self.assertEqual(results, reference_queries(p.record for p in parsed if p.record))
                validate_results(results, len(cases) - malformed)

    def test_byte_total_beyond_bigint_fails_the_run_instead_of_storing_a_wrong_number(self):
        # MongoDB's $sum turns an overflowing long total into a double; the shared
        # contract must reject it rather than load an inexact total into BIGINT.
        with self.assertRaisesRegex(ValueError, "total_bytes must be an integer"):
            self.run_controller([log(size=str(MAX_BYTES)) + log(size="1")], 10)

    def test_all_malformed_input_gives_empty_results(self):
        pipe, stats, malformed, results = self.run_controller(["bad\nalso bad\n"], 10)
        self.assertEqual((malformed, results), (2, {"q1": [], "q2": [], "q3": []}))


class RunIsolationTests(MongoTestCase):
    def test_teardown_drops_only_this_runs_collections(self):
        other = self.new_pipeline()
        other.process_batch(1, [log()])
        pipe = MongoDBPipeline()
        pipe.setup("test_" + uuid.uuid4().hex)
        pipe.process_batch(1, [log()])
        names = (pipe.STAGING, pipe.PARSED)
        pipe.teardown()
        remaining = set(MongoClient(MONGO_URI)[TEST_DB].list_collection_names())
        self.assertFalse(remaining & set(names))
        self.assertIn(other.PARSED, remaining)

    def test_keep_run_data_option_preserves_collections(self):
        pipe = MongoDBPipeline()
        pipe.setup("test_" + uuid.uuid4().hex)
        pipe.process_batch(1, [log()])
        parsed = pipe.PARSED
        with patch.dict(os.environ, {"MONGO_KEEP_RUN_DATA": "1"}):
            pipe.teardown()
        client = MongoClient(MONGO_URI)
        self.assertIn(parsed, client[TEST_DB].list_collection_names())
        client[TEST_DB].drop_collection(parsed)

    def test_existing_run_collections_are_refused(self):
        pipe = self.new_pipeline()
        clone = MongoDBPipeline()
        with self.assertRaisesRegex(RuntimeError, "already exist"):
            clone.setup(pipe.run_id)
        self.assertIsNone(clone.client)

    def test_batches_must_be_sequential_and_finalize_once(self):
        pipe = self.new_pipeline()
        with self.assertRaises(ValueError):
            pipe.process_batch(2, [log()])
        pipe.process_batch(1, [log()])
        pipe.finalize()
        with self.assertRaises(ValueError):
            pipe.finalize()
        with self.assertRaises(ValueError):
            pipe.process_batch(2, [log()])

    def test_engine_versions_are_recorded(self):
        pipe = self.new_pipeline()
        self.assertRegex(pipe.engine_versions["mongodb"], r"^[0-9]+\.[0-9]+")
        self.assertIn("standalone mongod", pipe.engine_versions["mode"])


if __name__ == "__main__":
    unittest.main()
