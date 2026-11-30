"""Pig adapter checks that do not require a Pig installation.

Native execution is covered by: python -m tests.integration_pig (Linux/WSL).
"""
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import unittest
from unittest.mock import patch

from pipelines.pig_pipeline import PigPipeline, json_rows
from pipelines.pig_runtime import NATIVE, OUTCOME_SCHEMA, PigRuntime, pig_path, render

PLACEHOLDERS = {
    "parse_batch.pig": {"udf_jar", "raw_batch", "parsed_output", "totals_output", "reasons_output", "outcome_schema"},
    "q1.pig": {"parsed_batches", "output", "outcome_schema"},
    "q2.pig": {"parsed_batches", "output", "outcome_schema"},
    "q3.pig": {"parsed_batches", "output", "outcome_schema"},
    "inspect_parsed.pig": {"parsed_batches", "output", "outcome_schema"},
}


def native(name):
    return (NATIVE/name).read_text(encoding="utf-8")


def store(directory, rows, success=True):
    """Write rows the way Pig JsonStorage lays out an output directory."""
    directory.mkdir(parents=True)
    (directory/"part-m-00000").write_text("".join(json.dumps(row)+"\n" for row in rows), encoding="utf-8")
    (directory/".pig_schema").write_text('{"fields": []}')
    (directory/".part-m-00000.crc").write_bytes(b"ignored checksum")
    if success:
        (directory/"_SUCCESS").write_text("")


class FakeNativeRun:
    """Stands in for Pig: writes the totals/reasons a parse script would produce."""

    def __init__(self, input_records, malformed, reasons):
        self.input_records, self.malformed, self.reasons = input_records, malformed, reasons
        self.raw_bytes = None

    def __call__(self, stage, template, values):  # patched onto the class unbound: no adapter argument
        self.raw_bytes = Path(values["raw_batch"]).read_bytes()
        store(Path(values["parsed_output"]), [])
        store(Path(values["totals_output"]), [{"input_records": self.input_records,
                                               "malformed_records": self.malformed}])
        store(Path(values["reasons_output"]), [{"reason": r, "records": n} for r, n in self.reasons.items()])


def adapter(folder):
    pipeline = PigPipeline(work_directory=folder)
    pipeline.run_id, pipeline._next_batch_id, pipeline._finalized = "test", 1, False
    pipeline.directory = Path(folder)/"run"
    pipeline.directory.mkdir()
    pipeline.udf_jar = Path(folder)/"nasa-pig.jar"
    pipeline.stages, pipeline.batch_metadata, pipeline.parsed_batches = [], {}, []
    return pipeline


class PigScriptTests(unittest.TestCase):
    def test_paths_keep_spaces_but_reject_pig_and_glob_syntax(self):
        self.assertEqual(pig_path("/tmp/My Final Projects/run"), "/tmp/My Final Projects/run")
        for unsafe in ("/tmp/a,b", "/tmp/$run", "/tmp/a'b", '/tmp/a"b', "/tmp/a\\b", "/tmp/a*",
                       "/tmp/a?", "/tmp/{a}", "/tmp/[a]", "/tmp/new\nline", ""):
            with self.subTest(path=unsafe), self.assertRaises(ValueError):
                pig_path(unsafe)

    def test_every_native_script_has_exactly_the_expected_placeholders(self):
        self.assertEqual({path.name for path in NATIVE.glob("*.pig")}, set(PLACEHOLDERS))
        for name, expected in PLACEHOLDERS.items():
            with self.subTest(script=name):
                values = {placeholder: "VALUE" for placeholder in expected}
                rendered = render(native(name), values)
                self.assertNotIn("$", rendered)
                with self.assertRaises(ValueError):
                    render(native(name), {**values, "unused": "x"})
                with self.assertRaises(ValueError):
                    render(native(name), {k: v for k, v in values.items() if k != "outcome_schema"})

    def test_queries_are_global_and_native(self):
        q2, q3 = native("q2.pig"), native("q3.pig")
        # Distinct hosts come from a global (resource, host) grouping, then a resource grouping;
        # the top 20 are taken only after every resource is totalled.
        self.assertLess(q2.index("GROUP records BY (resource_path, host)"), q2.index("GROUP resource_hosts BY resource_path"))
        self.assertLess(q2.index("GROUP resource_hosts BY resource_path"), q2.index("LIMIT ranked 20"))
        self.assertIn("ORDER resources BY request_count DESC, resource_path ASC", q2)
        self.assertIn("status_code >= 400 AND status_code <= 599", q3)
        self.assertIn("(double) error_request_count / (double) total_request_count", q3)
        for name in ("q1.pig", "q2.pig", "q3.pig"):
            self.assertIn("FILTER outcomes BY valid", native(name))
            self.assertRegex(native(name), r"STORE \w+ INTO '\$output' USING JsonStorage\(\);")
        self.assertIn("USING nasa.pig.LfLineLoader()", native("parse_batch.pig"))
        self.assertIn("COUNT_STAR(flags) AS input_records", native("parse_batch.pig"))

    def test_udf_schema_matches_the_staged_outcome_schema(self):
        udf = native("ParseLog.java")
        names = re.findall(r'"(\w+)"', udf[udf.index("NAMES"):])[:11]
        self.assertEqual(names, [field.split(":")[0].strip() for field in OUTCOME_SCHEMA.split(",")])
        self.assertIn("NasaParser.parse", udf)
        self.assertIn("ISO_8859_1", native("LfLineLoader.java"))


POSIX_PATHS = unittest.skipIf(os.sep != "/", "Pig paths are POSIX; the native runtime runs in Linux/WSL")


class PigTransportTests(unittest.TestCase):
    def test_json_rows_preserve_resource_names_and_long_bytes(self):
        with tempfile.TemporaryDirectory() as folder:
            row = {"resource_path": '/a"b\tc', "request_count": 1, "total_bytes": 2**63-1, "distinct_host_count": 1}
            store(Path(folder)/"q2", [row])
            self.assertEqual(json_rows(Path(folder)/"q2"), [row])
            store(Path(folder)/"empty", [])
            self.assertEqual(json_rows(Path(folder)/"empty"), [])
            store(Path(folder)/"unfinished", [row], success=False)
            with self.assertRaisesRegex(RuntimeError, "did not complete"):
                json_rows(Path(folder)/"unfinished")

    @POSIX_PATHS
    def test_batch_accounting_comes_from_pig_and_is_checked(self):
        lines = ["good\n", "cr\rinside\n", "no newline at end of input"]
        with tempfile.TemporaryDirectory() as folder:
            pipeline = adapter(folder)
            fake = FakeNativeRun(3, 2, {"invalid_envelope": 1, "invalid_bytes": 1})
            with patch.object(PigPipeline, "_pig", fake):
                self.assertEqual(pipeline.process_batch(1, lines), 2)
            self.assertEqual(fake.raw_bytes, b"good\ncr\rinside\nno newline at end of input\n")
            self.assertEqual(pipeline.batch_metadata[1], {"input": 3, "valid": 1, "malformed": 2,
                "malformed_reasons": {"invalid_envelope": 1, "invalid_bytes": 1}})
            self.assertEqual(pipeline.parsed_batches, [pipeline.directory/"parsed"/"batch-000001"])
            self.assertFalse((pipeline.directory/"raw"/"batch-000001.log").exists())
        for wrong in (FakeNativeRun(2, 0, {}), FakeNativeRun(3, 1, {"invalid_envelope": 2})):
            with self.subTest(input=wrong.input_records, malformed=wrong.malformed), \
                    tempfile.TemporaryDirectory() as folder, patch.object(PigPipeline, "_pig", wrong):
                pipeline = adapter(folder)
                with self.assertRaises(RuntimeError):
                    pipeline.process_batch(1, lines)
                self.assertEqual(pipeline.parsed_batches, [])

    @POSIX_PATHS
    def test_final_queries_read_every_staged_batch(self):
        with tempfile.TemporaryDirectory() as folder:
            pipeline = adapter(folder)
            pipeline.parsed_batches = [pipeline.directory/"parsed"/f"batch-{i:06d}" for i in (1, 2, 3)]
            calls = []

            def fake(_, stage, template, values):
                calls.append((stage, values["parsed_batches"]))
                rows = {"q1": [{"log_date": "1995-07-02", "status_code": 200, "request_count": 1, "total_bytes": 1},
                               {"log_date": "1995-07-01", "status_code": 404, "request_count": 1, "total_bytes": 0}],
                        "q2": [{"resource_path": "/b", "request_count": 1, "total_bytes": 1, "distinct_host_count": 1},
                               {"resource_path": "/a", "request_count": 1, "total_bytes": 0, "distinct_host_count": 1}],
                        "q3": [{"log_date": "1995-07-02", "log_hour": 0, "error_request_count": 0,
                                "total_request_count": 1, "error_rate": 0.0, "distinct_error_hosts": 0}]}[stage]
                store(Path(values["output"]), rows)

            with patch.object(PigPipeline, "_pig", fake):
                results = pipeline.finalize()
            expected = ",".join(str(path) for path in pipeline.parsed_batches)
            self.assertEqual(calls, [("q1", expected), ("q2", expected), ("q3", expected)])
            self.assertEqual([row["log_date"] for row in results["q1"]], ["1995-07-01", "1995-07-02"])
            self.assertEqual([row["resource_path"] for row in results["q2"]], ["/a", "/b"])
            with self.assertRaises(ValueError):
                pipeline.finalize()

    def test_teardown_keeps_evidence_and_drops_bulky_run_data(self):
        with tempfile.TemporaryDirectory() as folder:
            pipeline = adapter(folder)
            for name in ("raw", "parsed", "pig-tmp", "results"):
                (pipeline.directory/name).mkdir()
            with patch.dict(os.environ, {"PIG_KEEP_RUN_DATA": "0"}):
                pipeline.teardown()
            self.assertEqual(sorted(p.name for p in pipeline.directory.iterdir()), ["results", "stages.json"])

    def test_parser_version_change_requires_explicit_pig_update(self):
        with patch("pipelines.pig_pipeline.PARSER_VERSION", "new-contract"):
            with self.assertRaisesRegex(RuntimeError, "parser must be updated"):
                PigPipeline().setup("test_version")

    @unittest.skipUnless(sys.platform.startswith("linux"), "Native runtime runs in Linux/WSL")
    def test_missing_runtime_fails_before_execution(self):
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {
                "PIG_HOME": folder, "PIG_JAVA_HOME": folder, "PIG_HADOOP_HOME": folder, "PIG_STATE_DIR": folder}):
            with self.assertRaisesRegex(RuntimeError, "runtime is missing"):
                PigRuntime()

    @unittest.skipIf(sys.platform.startswith("linux"), "Checks the non-Linux guard")
    def test_runtime_requires_linux(self):
        with self.assertRaisesRegex(RuntimeError, "Linux/WSL"):
            PigRuntime()


if __name__ == "__main__":
    unittest.main()
