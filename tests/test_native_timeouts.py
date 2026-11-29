"""A stalled native process must raise an error, not become a successful job."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from pipelines.hadoop_runner import HadoopRunner
from pipelines.hive_runtime import HiveRuntime
from pipelines.timeouts import command_timeout


class NativeTimeoutTests(unittest.TestCase):
    def test_timeout_configuration_rejects_invalid_values(self):
        for value in ("0", "-1", "nan", "inf", "not-a-number"):
            with self.subTest(value=value), patch.dict(os.environ, {"TEST_NATIVE_TIMEOUT": value}):
                with self.assertRaises(ValueError):
                    command_timeout("TEST_NATIVE_TIMEOUT", 30)
        with patch.dict(os.environ, {"TEST_NATIVE_TIMEOUT": "2.5"}):
            self.assertEqual(command_timeout("TEST_NATIVE_TIMEOUT", 30), 2.5)

    def test_stalled_hive_client_is_terminated_and_reported(self):
        with tempfile.TemporaryDirectory() as folder:
            runtime = HiveRuntime.__new__(HiveRuntime)
            runtime.state = Path(folder)
            runtime.url = "unused"
            runtime.command = lambda *arguments: [sys.executable, "-c", "import time; time.sleep(60)"]
            with self.assertRaisesRegex(RuntimeError, "timed out"):
                runtime.beeline(Path(folder)/"query.sql", Path(folder)/"client.log", timeout=.1)

    def test_timed_out_hadoop_job_is_not_added_to_successful_jobs(self):
        with tempfile.TemporaryDirectory() as folder:
            runner = HadoopRunner.__new__(HadoopRunner)
            runner.directory, runner.jobs = Path(folder), []
            runner.java, runner.classpath = "java", "unused"
            with patch("pipelines.hadoop_runner.subprocess.run", side_effect=subprocess.TimeoutExpired("java", .1)):
                with self.assertRaisesRegex(RuntimeError, "timed out"):
                    runner.run("timeout", [Path(folder)/"input"], "unused")
            self.assertEqual(runner.jobs, [])


if __name__ == "__main__":
    unittest.main()
