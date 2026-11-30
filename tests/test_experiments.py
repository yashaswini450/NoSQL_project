"""Experiment runner and equivalence-report tests that need no native engine (Member 2)."""
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from db.postgres_loader import RelationalResultLoader
from db.verify_runs import diff_runs
from scripts import run_experiments as experiments
from tests.test_integration_contract import expected_results
import verify_equivalence

ROOT = Path(__file__).resolve().parents[1]


class ScheduleTests(unittest.TestCase):
    def test_order_rotates_and_every_cell_appears_once(self):
        pipelines = ["mongodb", "mapreduce", "pig", "hive"]
        schedule = experiments.build_schedule(pipelines, [100000, 500000], 3)
        self.assertEqual(len(schedule), 2*3*4)
        self.assertEqual(len({experiments.cell_key(c) for c in schedule}), len(schedule))
        first = [[c["pipeline"] for c in schedule if c["batch_size"] == 100000 and c["repetition"] == r]
                 for r in (1, 2, 3)]
        self.assertEqual(first, [pipelines, pipelines[1:]+pipelines[:1], pipelines[2:]+pipelines[:2]])
        # batch sizes run as separate blocks, smaller first as given
        self.assertEqual([c["batch_size"] for c in schedule], [100000]*12 + [500000]*12)

    def test_two_backends_alternate_who_goes_first(self):
        schedule = experiments.build_schedule(["mongodb", "mapreduce"], [10], 3)
        self.assertEqual([c["pipeline"] for c in schedule if c["position"] == 1],
                         ["mongodb", "mapreduce", "mongodb"])


def fake_state(runtimes):
    attempts, seq = [], 0
    for (pipeline, batch_size), values in runtimes.items():
        for repetition, value in enumerate(values, 1):
            seq += 1
            status = "FAILED" if value is None else "SUCCESS"
            attempt = {"seq": seq, "pipeline": pipeline, "batch_size": batch_size, "repetition": repetition,
                       "position": 1, "attempt": 1, "status": status, "log": f"logs/{seq}.log"}
            if value is None:
                attempt["error"] = "RuntimeError: boom | with pipe"
            else:
                attempt.update(run_id=f"{seq:032x}", runtime_seconds=value, records=1000, batches=10,
                               malformed=3, avg_batch_size=100.0, engine={"mongodb": "8.0.17"},
                               sources=[{"name": "Jul95", "records": 1000, "sha256": "ab"*32}])
            attempts.append(attempt)
    pipelines = sorted({p for p, _ in runtimes})
    sizes = sorted({b for _, b in runtimes})
    return {"config": {"inputs": ["/data/Jul95"], "pipelines": pipelines, "batch_sizes": sizes, "repetitions": 3},
            "machine": {"cpu": "test cpu", "logical_cpus": 4, "memory_gib": 8, "platform": "Linux", "wsl": True,
                        "python": "3.x", "git_commit": "abc", "git_dirty": False},
            "attempts": attempts, "unavailable": {"pig": "no adapter yet"},
            "equivalence": [{"batch_size": 10, "baseline": "a", "baseline_pipeline": "mongodb", "other": "b",
                             "other_pipeline": "mapreduce", "equivalent": False, "reason": "Per-batch counts differ"}]}


class SummaryTests(unittest.TestCase):
    def test_medians_ignore_failed_attempts(self):
        state = fake_state({("mongodb", 10): [30.0, None, 10.0, 20.0], ("mapreduce", 10): [None, None]})
        rows = {row["pipeline"]: row for row in experiments.summarise(state)}
        self.assertEqual((rows["mongodb"]["median_seconds"], rows["mongodb"]["successful_runs"],
                          rows["mongodb"]["failed_attempts"]), (20.0, 3, 1))
        self.assertEqual(rows["mongodb"]["records_per_second"], 50)
        self.assertEqual((rows["mapreduce"]["successful_runs"], rows["mapreduce"]["failed_attempts"]), (0, 2))
        self.assertNotIn("median_seconds", rows["mapreduce"])

    def test_markdown_lists_environment_failures_and_differences(self):
        state = fake_state({("mongodb", 10): [30.0, None, 10.0, 20.0], ("mapreduce", 10): [None]})
        state["summary"] = experiments.summarise(state)
        with tempfile.TemporaryDirectory() as folder:
            experiments.write_markdown(state, Path(folder))
            text = (Path(folder)/"summary.md").read_text(encoding="utf-8")
        for needle in ("test cpu (4 logical CPUs)", "(WSL2)", "| 10 | mongodb | 20.00 | 10.00 | 30.00 | 3 | 1 |",
                       "| 10 | mapreduce | - |", "Not measured (unavailable): pig", "0/1 successful runs matched",
                       "DIFFERENT: mapreduce b vs mongodb a", "RuntimeError: boom / with pipe", "`" + "ab"*32 + "`"):
            self.assertIn(needle, text)

    def test_resume_refuses_a_different_configuration(self):
        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder)
            state = {"state_version": experiments.STATE_VERSION, "config": {"inputs": ["a"]}, "attempts": []}
            experiments.save_state(state, directory)
            self.assertEqual(experiments.load_state(directory, {"inputs": ["a"]})["config"], {"inputs": ["a"]})
            with self.assertRaises(SystemExit):
                experiments.load_state(directory, {"inputs": ["b"]})
            self.assertTrue((directory/"attempts.csv").is_file())


class CommandLineTests(unittest.TestCase):
    def runner(self, *arguments):
        return subprocess.run([sys.executable, str(ROOT/"scripts/run_experiments.py"), *arguments],
                              capture_output=True, text=True, cwd=ROOT)

    def test_plan_only_prints_rotated_schedule(self):
        with tempfile.NamedTemporaryFile(suffix=".log") as source:
            done = self.runner("--input", source.name, "--pipelines", "mongodb", "hive", "--plan-only")
        self.assertEqual(done.returncode, 0, done.stderr)
        lines = done.stdout.strip().splitlines()
        self.assertEqual(len(lines), 2*3*2)
        self.assertIn("rep 2  #1  hive", lines[2])

    def test_invalid_arguments_are_rejected(self):
        with tempfile.NamedTemporaryFile(suffix=".log") as source:
            for arguments in (("--input", "missing.log"),
                              ("--input", source.name, "--repetitions", "0"),
                              ("--input", source.name, "--pipelines", "mongodb", "mongodb")):
                with self.subTest(arguments=arguments):
                    done = self.runner(*arguments, "--plan-only")
                    self.assertEqual(done.returncode, 2)


class StoredDifferenceTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.loader = RelationalResultLoader(sqlite_path=str(Path(self.folder.name)/"test.db"), prefer_sqlite=True)
        self.loader.init_schema()
        for run_id, pipeline in (("one", "mapreduce"), ("two", "mongodb"), ("three", "hive")):
            self.loader.write_run(run_id=run_id, pipeline_name=pipeline, executed_at="2026-11-30",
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

    def test_diff_lists_changed_columns_and_missing_keys(self):
        self.loader.conn.execute("UPDATE q1_daily_traffic_summary SET total_bytes=21 WHERE run_id='two' AND status_code=200")
        self.loader.conn.execute("UPDATE q2_top_requested_resources SET resource_path='/b' WHERE run_id='two'")
        self.loader.commit()
        report = diff_runs(self.loader, "one", "two")
        self.assertEqual(report["q1"]["different_count"], 1)
        self.assertEqual(report["q1"]["different"][0]["columns"], ["total_bytes"])
        self.assertEqual((report["q2"]["only_in_a"], report["q2"]["only_in_b"]), ([["/a"]], [["/b"]]))
        self.assertEqual(report["q3"]["different_count"], 0)

    def test_rate_within_tolerance_is_not_a_difference(self):
        self.loader.conn.execute("UPDATE q3_hourly_error_analysis SET error_rate=error_rate+1e-12 WHERE run_id='two'")
        self.loader.commit()
        self.assertEqual(diff_runs(self.loader, "one", "two")["q3"]["different_count"], 0)

    def test_compare_all_keeps_going_after_a_difference(self):
        self.loader.conn.execute("UPDATE q1_daily_traffic_summary SET request_count=1 WHERE run_id='two' AND status_code=200")
        self.loader.commit()
        with redirect_stdout(io.StringIO()):
            checks = verify_equivalence.compare_all(self.loader, ["one", "two", "three"])
        self.assertEqual([c["equivalent"] for c in checks], [False, True])
        self.assertIn("differences", checks[0])
        json.dumps(checks, default=str)  # the --output report must be serialisable


if __name__ == "__main__":
    unittest.main()
