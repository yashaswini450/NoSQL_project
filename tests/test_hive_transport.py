"""Hive boundary checks that do not require a running Hive service."""
import json
import os
from pathlib import Path
import tempfile
import sys
import unittest
from unittest.mock import patch

from pipelines.hive_pipeline import HivePipeline, sql_path
from pipelines.hive_runtime import HiveRuntime


class HiveTransportTests(unittest.TestCase):
    def test_sql_paths_preserve_spaces_and_escape_quotes(self):
        self.assertEqual(sql_path(Path("/tmp/a b/c'd")), "'/tmp/a b/c\\'d'")
        self.assertNotIn("%20", sql_path(Path("/tmp/a b")))
        with self.assertRaises(ValueError):
            sql_path(Path("/tmp/new\nline"))

    def test_native_json_transport_preserves_resource_names_and_long_bytes(self):
        with tempfile.TemporaryDirectory() as folder:
            adapter = HivePipeline()
            adapter.directory = Path(folder)
            output = adapter.directory/"q2"
            output.mkdir()
            row = {"resource_path": '/a"b\tc', "request_count": 1,
                   "total_bytes": 2**63-1, "distinct_host_count": 1}
            (output/"000000_0").write_text(json.dumps(row)+"\n", encoding="utf-8")
            (output/"_SUCCESS").write_text("")
            (output/".000000_0.crc").write_bytes(b"ignored checksum")
            self.assertEqual(adapter._rows("q2"), [row])
            (adapter.directory/"empty").mkdir()
            self.assertEqual(adapter._rows("empty"), [])
            with self.assertRaises(FileNotFoundError):
                adapter._rows("missing")

    def test_parser_version_change_requires_explicit_hive_update(self):
        with patch("pipelines.hive_pipeline.PARSER_VERSION", "new-contract"):
            with self.assertRaisesRegex(RuntimeError, "parser must be updated"):
                HivePipeline().setup("test_version")

    @unittest.skipUnless(sys.platform.startswith("linux"), "Native runtime runs in Linux/WSL")
    def test_missing_runtime_fails_before_execution(self):
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {
                "HIVE_HOME": folder, "HIVE_JAVA_HOME": folder,
                "HIVE_HADOOP_HOME": folder, "TEZ_HOME": folder, "HIVE_STATE_DIR": folder}):
            with self.assertRaisesRegex(RuntimeError, "runtime is missing"):
                HiveRuntime()


if __name__ == "__main__":
    unittest.main()
