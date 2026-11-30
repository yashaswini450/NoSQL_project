"""PostgreSQL schema, loader and reporter tests against a real server (Member 4).

Each test class creates a throwaway database and drops it afterwards, so project
data is never touched. Skipped when PostgreSQL is unreachable.

  POSTGRES_ADMIN_DSN='dbname=postgres' python -m unittest tests.test_postgres_reporting
"""
import argparse
from contextlib import redirect_stdout
import io
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import uuid

from main import run
from pipelines.base import BaseETLPipeline

ROOT = Path(__file__).resolve().parents[1]
ADMIN_DSN = os.environ.get("POSTGRES_ADMIN_DSN", "dbname=postgres")

try:
    import psycopg2
    from psycopg2 import sql as pgsql
    _probe = psycopg2.connect(ADMIN_DSN, connect_timeout=3)
    _probe.close()
    POSTGRES_ERROR = None
except Exception as error:  # driver missing or server unreachable
    POSTGRES_ERROR = str(error)

from db.postgres_loader import RelationalResultLoader, schema_migrations  # noqa: E402
import reporter  # noqa: E402


def results(paths=("/a",)):
    """Valid final results for 3 valid records (2x200, 1x404) on one date and hour."""
    q2 = [{"resource_path": p, "request_count": 3, "total_bytes": 30, "distinct_host_count": 2} for p in paths]
    return {
        "q1": [{"log_date": "1995-07-01", "status_code": 200, "request_count": 2, "total_bytes": 20},
               {"log_date": "1995-07-01", "status_code": 404, "request_count": 1, "total_bytes": 10}],
        "q2": q2,
        "q3": [{"log_date": "1995-07-01", "log_hour": 0, "error_request_count": 1,
                "total_request_count": 3, "error_rate": 1/3, "distinct_error_hosts": 1}],
    }


class FixtureEngine(BaseETLPipeline):
    """Interface double: four raw lines, one malformed, fixed final results."""

    def __init__(self, name="mongodb", fail_at_batch=None, paths=("/a",)):
        self.name, self.fail_at_batch, self.paths = name, fail_at_batch, paths

    def process_batch(self, batch_id, raw_lines):
        self.check_batch(batch_id, raw_lines)
        if batch_id == self.fail_at_batch:
            raise RuntimeError(f"injected failure in batch {batch_id}")
        self._next_batch_id += 1
        return sum(line.startswith("bad") for line in raw_lines)

    def finalize(self):
        self._finalized = True
        return results(self.paths)


@unittest.skipIf(POSTGRES_ERROR, f"PostgreSQL unavailable: {POSTGRES_ERROR}")
class PostgresTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dbname = "nosql_test_" + uuid.uuid4().hex[:12]
        admin = psycopg2.connect(ADMIN_DSN)
        admin.autocommit = True
        admin.cursor().execute(pgsql.SQL("CREATE DATABASE {}").format(pgsql.Identifier(cls.dbname)))
        admin.close()
        cls.dsn = f"{ADMIN_DSN} dbname={cls.dbname}"  # later keywords win in libpq DSNs
        cls.folder = tempfile.TemporaryDirectory()
        cls.source = Path(cls.folder.name)/"raw.log"
        cls.source.write_bytes(b"good1\nbad2\ngood3\ngood4\n")

    @classmethod
    def tearDownClass(cls):
        cls.folder.cleanup()
        admin = psycopg2.connect(ADMIN_DSN)
        admin.autocommit = True
        admin.cursor().execute(pgsql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(pgsql.Identifier(cls.dbname)))
        admin.close()

    def setUp(self):
        self.loader = RelationalResultLoader(pg_dsn=self.dsn)
        self.loader.init_schema()

    def tearDown(self):
        self.loader.close()

    def scalar(self, query, params=()):
        cur = self.loader.conn.cursor()
        cur.execute(query, params)
        value = cur.fetchone()[0]
        self.loader.conn.rollback()
        return value

    def execute(self, engine, batch_size=2):
        options = argparse.Namespace(pipeline=engine.name, input=[str(self.source)], batch_size=batch_size,
                                     dsn=self.dsn, dry_run=False)
        loader = RelationalResultLoader(pg_dsn=self.dsn)
        with redirect_stdout(io.StringIO()):
            return run(options, pipeline=engine, loader=loader)

    def report(self, **kwargs):
        output = io.StringIO()
        with redirect_stdout(output):
            reporter.display_run_report(self.loader, **kwargs)
        return output.getvalue()


class MigrationTests(PostgresTestCase):
    def test_every_migration_recorded_once_and_reapply_is_noop(self):
        expected = [version for version, _, _ in schema_migrations()]
        cur = self.loader.conn.cursor()
        cur.execute("SELECT version FROM schema_migrations ORDER BY version")
        self.assertEqual([row[0] for row in cur.fetchall()], expected)
        self.loader.conn.rollback()
        self.assertEqual(self.loader._apply_migrations(), [])
        self.assertTrue(all(item["applied_at"] for item in self.loader.migration_status()))

    def test_status_constraint_rejects_unknown_status(self):
        cur = self.loader.conn.cursor()
        with self.assertRaises(psycopg2.errors.CheckViolation):
            cur.execute("""INSERT INTO etl_run_metadata (run_id, pipeline_name, input_dataset, configured_batch_size,
                           total_batches, total_records_processed, valid_records_count, malformed_record_count,
                           avg_batch_size, runtime_seconds, status) VALUES ('x','mongodb','f',1,1,1,1,0,1,0,'DONE')""")
        self.loader.conn.rollback()

    def test_edited_migration_is_refused(self):
        cur = self.loader.conn.cursor()
        cur.execute("UPDATE schema_migrations SET checksum = repeat('0', 64) WHERE version = 2")
        self.loader.conn.commit()
        try:
            with self.assertRaisesRegex(RuntimeError, "edited after it was applied"):
                self.loader.init_schema()
        finally:
            _, _, path = schema_migrations()[1]
            from db.postgres_loader import _read_migration
            cur = self.loader.conn.cursor()
            cur.execute("UPDATE schema_migrations SET checksum = %s WHERE version = 2", (_read_migration(path)[1],))
            self.loader.conn.commit()


class LegacyUpgradeTests(unittest.TestCase):
    """A database created by the pre-migration loader keeps its rows and becomes current."""

    @unittest.skipIf(POSTGRES_ERROR, f"PostgreSQL unavailable: {POSTGRES_ERROR}")
    def test_legacy_rows_survive_and_stay_unreportable(self):
        dbname = "nosql_test_legacy_" + uuid.uuid4().hex[:8]
        admin = psycopg2.connect(ADMIN_DSN)
        admin.autocommit = True
        admin.cursor().execute(pgsql.SQL("CREATE DATABASE {}").format(pgsql.Identifier(dbname)))
        try:
            dsn = f"{ADMIN_DSN} dbname={dbname}"
            legacy = psycopg2.connect(dsn)
            with legacy, legacy.cursor() as cur:  # what the old init_schema() executed
                cur.execute((ROOT/"db/schema.sql").read_text(encoding="utf-8"))
                cur.execute("""INSERT INTO etl_run_metadata (run_id, pipeline_name, input_dataset,
                               configured_batch_size, total_batches, total_records_processed, valid_records_count,
                               malformed_record_count, avg_batch_size, runtime_seconds)
                               VALUES ('old_run','mapreduce','Jul95',10,1,5,5,0,5,1.5)""")
            legacy.close()
            loader = RelationalResultLoader(pg_dsn=dsn)
            try:
                self.assertEqual(loader._apply_migrations(), [v for v, _, _ in schema_migrations()])
                cur = loader.conn.cursor()
                cur.execute("SELECT status FROM etl_run_metadata WHERE run_id='old_run'")
                self.assertEqual(cur.fetchone()[0], "LEGACY")
                loader.conn.rollback()
                self.assertEqual(reporter.list_runs(loader), [])
                with self.assertRaisesRegex(reporter.ReportError, "status LEGACY"):
                    reporter.select_run(loader, "old_run")
            finally:
                loader.close()
        finally:
            admin.cursor().execute(pgsql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(pgsql.Identifier(dbname)))
            admin.close()


class LoaderLifecycleTests(PostgresTestCase):
    def test_successful_run_is_stored_with_metadata_and_final_scope(self):
        run_id, runtime, stats, malformed, _ = self.execute(FixtureEngine("mongodb"))
        self.assertEqual(self.scalar("SELECT status FROM etl_run_metadata WHERE run_id=%s", (run_id,)), "SUCCESS")
        self.assertAlmostEqual(float(self.scalar("SELECT runtime_seconds FROM etl_run_metadata WHERE run_id=%s",
                                                 (run_id,))), runtime, places=3)
        self.assertEqual(stats.sizes, [2, 2])
        self.assertEqual(malformed, 1)
        self.assertEqual(self.scalar("SELECT avg_batch_size FROM etl_run_metadata WHERE run_id=%s", (run_id,)), 2)
        self.assertEqual(self.scalar("SELECT COUNT(*) FROM etl_batch_metadata WHERE run_id=%s", (run_id,)), 2)
        for table in ("q1_daily_traffic_summary", "q2_top_requested_resources", "q3_hourly_error_analysis"):
            self.assertEqual(self.scalar(f"SELECT COUNT(DISTINCT batch_id) FROM {table} WHERE run_id=%s",
                                         (run_id,)), 1)
            self.assertEqual(self.scalar(f"SELECT MAX(batch_id) FROM {table} WHERE run_id=%s", (run_id,)), 2)
        rate = self.scalar("SELECT error_rate FROM q3_hourly_error_analysis WHERE run_id=%s", (run_id,))
        self.assertLessEqual(abs(float(rate) - 1/3), 1e-12)
        self.assertEqual(self.scalar("SELECT COUNT(*) FROM etl_successful_runs WHERE run_id=%s", (run_id,)), 1)

    def test_failed_run_is_logged_separately_and_never_reported(self):
        run_id = None
        with self.assertRaisesRegex(RuntimeError, "injected failure in batch 2"):
            self.execute(FixtureEngine("hive", fail_at_batch=2))
        cur = self.loader.conn.cursor()
        cur.execute("""SELECT run_id, failed_stage, batches_completed, records_read, error_type, input_dataset
                       FROM etl_run_failures WHERE pipeline_name='hive' ORDER BY failed_at DESC LIMIT 1""")
        run_id, stage, done, read, error_type, dataset = cur.fetchone()
        self.loader.conn.rollback()
        self.assertEqual((stage, done, read, error_type, dataset), ("batch 2", 1, 2, "RuntimeError", "raw.log"))
        self.assertEqual(self.scalar("SELECT COUNT(*) FROM etl_run_metadata WHERE run_id=%s", (run_id,)), 0)
        self.assertEqual(self.scalar("SELECT COUNT(*) FROM etl_batch_metadata WHERE run_id=%s", (run_id,)), 0)
        with self.assertRaisesRegex(reporter.ReportError, "FAILED during batch 2"):
            reporter.select_run(self.loader, run_id)

    def test_interrupted_finalisation_is_not_reportable(self):
        run_id = "interrupted_" + uuid.uuid4().hex[:8]
        self.loader.write_run(run_id=run_id, pipeline_name="pig", executed_at="2026-11-30T10:00:00+05:30",
            batch_size=2, num_batches=2, total_records=4, malformed_record_count=1,
            batch_meta=[{"batch_id": 1, "batch_size": 2, "malformed_count": 1, "runtime_seconds": .1},
                        {"batch_id": 2, "batch_size": 2, "malformed_count": 0, "runtime_seconds": .1}],
            results=results(), config={"result_scope": "FINAL", "result_batch_id": 2, "sources": [{"name": "f"}]})
        self.loader.commit()  # the process "dies" before save_runtime
        self.assertNotIn(run_id, [r["run_id"] for r in reporter.list_runs(self.loader)])
        with self.assertRaisesRegex(reporter.ReportError, "status FINALIZING"):
            reporter.select_run(self.loader, run_id)

    def test_partial_sql_load_rolls_back_everything(self):
        run_id = "rollback_" + uuid.uuid4().hex[:8]
        original = self.loader.save_q3_results
        self.loader.save_q3_results = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("disk full"))
        try:
            with self.assertRaisesRegex(RuntimeError, "disk full"):
                self.loader.write_run(run_id=run_id, pipeline_name="mongodb", executed_at="2026-11-30",
                    batch_size=4, num_batches=1, total_records=3, malformed_record_count=0,
                    batch_meta=[{"batch_id": 1, "batch_size": 3, "malformed_count": 0, "runtime_seconds": .1}],
                    results=results(), config={"result_scope": "FINAL", "result_batch_id": 1, "sources": []})
        finally:
            self.loader.save_q3_results = original
        self.loader.conn.rollback()
        for table in ("etl_run_metadata", "etl_batch_metadata", "q1_daily_traffic_summary",
                      "q2_top_requested_resources"):
            self.assertEqual(self.scalar(f"SELECT COUNT(*) FROM {table} WHERE run_id=%s", (run_id,)), 0)

    def test_runtime_cannot_be_saved_for_unknown_or_finished_run(self):
        with self.assertRaisesRegex(RuntimeError, "not awaiting its runtime"):
            self.loader.save_runtime("no_such_run", 1.0)
        self.loader.conn.rollback()
        run_id = self.execute(FixtureEngine("mapreduce"))[0]
        with self.assertRaisesRegex(RuntimeError, "not awaiting its runtime"):
            self.loader.save_runtime(run_id, 99.0)
        self.loader.conn.rollback()


class ReporterTests(PostgresTestCase):
    def test_report_shows_required_metadata_and_all_queries(self):
        run_id = self.execute(FixtureEngine("mongodb"))[0]
        text = self.report(run_id=run_id)
        for needle in ("Selected Pipeline       : MONGODB", f"Run Identifier (run_id) : {run_id}",
                       "Total ETL Runtime", "Configured Batch Size   : 2 records",
                       "Non-Empty Batches (k)   : 2 batches (Batch IDs 1..2)",
                       "Malformed Record Count  : 1 records", "Average Batch Size      : 2.00",
                       "FINAL across batches 1..2", "Query 1 - Daily Traffic Summary",
                       "Query 2 - Top Requested Resources", "Query 3 - Hourly Error Analysis", "0.333333"):
            self.assertIn(needle, text)

    def test_latest_successful_run_per_backend(self):
        first = self.execute(FixtureEngine("mapreduce"))[0]
        second = self.execute(FixtureEngine("mapreduce"))[0]
        self.execute(FixtureEngine("hive"))
        selected = reporter.select_run(self.loader, pipeline_name="mapreduce")
        self.assertEqual(selected["run_id"], second)
        self.assertNotEqual(first, second)
        with self.assertRaisesRegex(reporter.ReportError, "No successful runs found for pipeline 'pig'"):
            reporter.select_run(self.loader, pipeline_name="pig")

    def test_q2_ties_use_byte_order_like_every_engine(self):
        run_id = self.execute(FixtureEngine("mongodb", paths=("/B", "/a")))[0]
        text = self.report(run_id=run_id)
        self.assertLess(text.index("| /B "), text.index("| /a "))

    def test_row_limit_and_all_rows(self):
        run_id = self.execute(FixtureEngine("mongodb"))[0]
        self.assertIn("Showing 1 of 2 rows", self.report(run_id=run_id, limit_rows=1))
        self.assertNotIn("Showing", self.report(run_id=run_id, limit_rows=None))

    def test_cli_exit_codes_and_views(self):
        run_id = self.execute(FixtureEngine("mongodb"))[0]
        with self.assertRaises(RuntimeError):
            self.execute(FixtureEngine("pig", fail_at_batch=1))

        def cli(*arguments):
            return subprocess.run([sys.executable, str(ROOT/"reporter.py"), "--pg-dsn", self.dsn, *arguments],
                                  capture_output=True, text=True, cwd=ROOT)

        ok = cli("--run-id", run_id, "--all-rows")
        self.assertEqual(ok.returncode, 0, ok.stderr)
        self.assertIn("Query 3 - Hourly Error Analysis", ok.stdout)
        missing = cli("--run-id", "does_not_exist")
        self.assertEqual(missing.returncode, 1)
        self.assertIn("not found", missing.stderr)
        listing = cli("--list-runs", "--include-failed")
        self.assertEqual(listing.returncode, 0, listing.stderr)
        self.assertIn("Failed executions", listing.stdout)
        self.assertIn("batch 1", listing.stdout)
        summary = cli("--summary")
        self.assertEqual(summary.returncode, 0, summary.stderr)
        self.assertIn("mongodb", summary.stdout)

    def test_stored_runs_compare_equal_across_backends(self):
        from db.verify_runs import compare_runs
        first = self.execute(FixtureEngine("mongodb"))[0]
        second = self.execute(FixtureEngine("mapreduce"))[0]
        with redirect_stdout(io.StringIO()):
            self.assertTrue(compare_runs(self.loader, first, second))


if __name__ == "__main__":
    unittest.main()
