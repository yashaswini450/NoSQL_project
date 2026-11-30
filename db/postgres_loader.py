"""
DAS 839 – NoSQL Systems (End Semester Project)
Member 4 Deliverable: PostgreSQL Result & Metadata Loader (`db/postgres_loader.py`)

Responsibilities:
1. Connect to PostgreSQL (via `psycopg2`) and initialize the 5 relational tables
   defined in `db/schema.sql` BEFORE the ETL timer `t_start` begins.
2. Within the ETL runtime window (`t_start` -> `t_end`), insert:
   - Run-level execution metadata (`etl_run_metadata`)
   - Per-batch execution metadata (`etl_batch_metadata`, `batch_id = 1..k`)
   - Aggregated outputs for Query 1, Query 2, and Query 3 tagged with:
     `(run_id, pipeline_name, batch_id, executed_at)`
3. Commit the transaction immediately before `t_end` is recorded.
"""

import argparse
import hashlib
import json
import datetime
import os
import re
import sqlite3
from pipelines.contracts import RESULT_COLUMNS, validate_results
from typing import Any, Dict, Iterable, List, Optional, Tuple

try:
    import psycopg2
    from psycopg2.extras import execute_values
    HAS_PSYCOPG2 = True
except ImportError:
    HAS_PSYCOPG2 = False


DEFAULT_PG_DSN = os.environ.get(
    "POSTGRES_DSN",
    "dbname=nosql_project user=postgres host=localhost port=5432"
)
DEFAULT_SQLITE_FALLBACK = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "db",
    "nosql_results_local.db"
)
SCHEMA_SQL_PATH = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    "schema.sql"
)
MIGRATIONS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "migrations")
# Serialises concurrent schema upgrades (two reporters starting at once, for example).
MIGRATION_LOCK_KEY = 839_2026
MAX_ERROR_MESSAGE = 2000
REPORTABLE_STATUS = "SUCCESS"


def schema_migrations() -> List[Tuple[int, str, str]]:
    """Ordered (version, name, path). schema.sql is the version-1 baseline.

    Later changes are additive files db/migrations/NNN_name.sql. A migration that
    has been applied must never be edited; add a new numbered file instead.
    """
    items = [(1, "baseline", SCHEMA_SQL_PATH)]
    for filename in sorted(os.listdir(MIGRATIONS_DIR)):
        if not filename.endswith(".sql"):
            continue
        match = re.fullmatch(r"([0-9]{3})_([a-z0-9_]+)\.sql", filename)
        if match is None or int(match[1]) <= 1:
            raise RuntimeError(f"Migration files must be named NNN_name.sql with NNN >= 002: {filename}")
        items.append((int(match[1]), match[2], os.path.join(MIGRATIONS_DIR, filename)))
    versions = [version for version, _, _ in items]
    if len(set(versions)) != len(versions):
        raise RuntimeError("Two migration files share a version number")
    return items


def _read_migration(path: str) -> Tuple[str, str]:
    """Return (sql, checksum); line endings are normalised so Windows checkouts agree."""
    with open(path, "r", encoding="utf-8") as source:
        sql = source.read().replace("\r\n", "\n")
    return sql, hashlib.sha256(sql.encode("utf-8")).hexdigest()


class RelationalResultLoader:
    """
    Unified relational loader for PostgreSQL (primary target per spec) with
    explicit SQLite compatibility mode for isolated tests only.
    """

    def __init__(self, pg_dsn: Optional[str] = None, sqlite_path: Optional[str] = None, prefer_sqlite: bool = False):
        self.pg_dsn = pg_dsn or DEFAULT_PG_DSN
        self.sqlite_path = sqlite_path or DEFAULT_SQLITE_FALLBACK
        self.backend = "postgresql"
        self.conn = None

        if not prefer_sqlite:
            if not HAS_PSYCOPG2:
                raise RuntimeError("Install psycopg2-binary before connecting to PostgreSQL")
            self.conn = psycopg2.connect(self.pg_dsn)
            return

        self.backend = "sqlite_compat"
        os.makedirs(os.path.dirname(os.path.abspath(self.sqlite_path)), exist_ok=True)
        self.conn = sqlite3.connect(self.sqlite_path)
        self.conn.row_factory = sqlite3.Row

    def init_schema(self) -> None:
        """
        Creates all 5 metadata and query result tables.
        NOTE: Must be called BEFORE `t_start` so table creation DDL is excluded from ETL runtime.
        """
        cur = self.conn.cursor()
        if self.backend == "postgresql":
            self._apply_migrations()
            return
        else:
            # SQLite-compatible translation of schema.sql
            cur.executescript(
                """
                CREATE TABLE IF NOT EXISTS etl_run_metadata (
                    run_id                  TEXT PRIMARY KEY,
                    pipeline_name           TEXT NOT NULL,
                    input_dataset           TEXT NOT NULL,
                    configured_batch_size   INTEGER NOT NULL,
                    total_batches           INTEGER NOT NULL,
                    total_records_processed INTEGER NOT NULL,
                    valid_records_count     INTEGER NOT NULL,
                    malformed_record_count  INTEGER NOT NULL,
                    avg_batch_size          REAL NOT NULL,
                    runtime_seconds         REAL NOT NULL,
                    executed_at             TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS etl_batch_metadata (
                    run_id                  TEXT NOT NULL,
                    pipeline_name           TEXT NOT NULL,
                    batch_id                INTEGER NOT NULL,
                    batch_size              INTEGER NOT NULL,
                    valid_records           INTEGER NOT NULL,
                    malformed_records       INTEGER NOT NULL,
                    batch_runtime_seconds   REAL NOT NULL,
                    executed_at             TEXT NOT NULL,
                    PRIMARY KEY (run_id, batch_id)
                );

                CREATE TABLE IF NOT EXISTS q1_daily_traffic_summary (
                    run_id                  TEXT NOT NULL,
                    pipeline_name           TEXT NOT NULL,
                    batch_id                INTEGER NOT NULL,
                    executed_at             TEXT NOT NULL,
                    log_date                TEXT NOT NULL,
                    status_code             INTEGER NOT NULL,
                    request_count           INTEGER NOT NULL,
                    total_bytes             INTEGER NOT NULL,
                    PRIMARY KEY (run_id, batch_id, log_date, status_code)
                );

                CREATE TABLE IF NOT EXISTS q2_top_requested_resources (
                    run_id                  TEXT NOT NULL,
                    pipeline_name           TEXT NOT NULL,
                    batch_id                INTEGER NOT NULL,
                    executed_at             TEXT NOT NULL,
                    resource_path           TEXT NOT NULL,
                    request_count           INTEGER NOT NULL,
                    total_bytes             INTEGER NOT NULL,
                    distinct_host_count     INTEGER NOT NULL,
                    PRIMARY KEY (run_id, batch_id, resource_path)
                );

                CREATE TABLE IF NOT EXISTS q3_hourly_error_analysis (
                    run_id                  TEXT NOT NULL,
                    pipeline_name           TEXT NOT NULL,
                    batch_id                INTEGER NOT NULL,
                    executed_at             TEXT NOT NULL,
                    log_date                TEXT NOT NULL,
                    log_hour                INTEGER NOT NULL,
                    error_request_count     INTEGER NOT NULL,
                    total_request_count     INTEGER NOT NULL,
                    error_rate              REAL NOT NULL,
                    distinct_error_hosts    INTEGER NOT NULL,
                    PRIMARY KEY (run_id, batch_id, log_date, log_hour)
                );

                CREATE TABLE IF NOT EXISTS etl_run_failures (
                    failure_id              INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id                  TEXT NOT NULL,
                    pipeline_name           TEXT NOT NULL,
                    input_dataset           TEXT NOT NULL,
                    configured_batch_size   INTEGER NOT NULL,
                    batches_completed       INTEGER NOT NULL,
                    records_read            INTEGER NOT NULL,
                    failed_stage            TEXT NOT NULL,
                    error_type              TEXT NOT NULL,
                    error_message           TEXT NOT NULL,
                    elapsed_seconds         REAL,
                    failed_at               TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                );
                """
            )
        if self.backend != "postgresql":
            columns = {row[1] for row in cur.execute("PRAGMA table_info(etl_run_metadata)")}
            if "status" not in columns:
                cur.execute("ALTER TABLE etl_run_metadata ADD COLUMN status TEXT DEFAULT 'LEGACY'")
            if "config" not in columns:
                cur.execute("ALTER TABLE etl_run_metadata ADD COLUMN config TEXT DEFAULT '{}'")
        self.conn.commit()

    def _apply_migrations(self) -> List[int]:
        """Apply pending migrations in one locked transaction; return the versions applied."""
        cur = self.conn.cursor()
        applied_now = []
        try:
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK_KEY,))
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version     INTEGER PRIMARY KEY,
                    name        TEXT NOT NULL,
                    checksum    CHAR(64) NOT NULL,
                    applied_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
            cur.execute("SELECT version, checksum FROM schema_migrations")
            recorded = dict(cur.fetchall())
            for version, name, path in schema_migrations():
                sql, checksum = _read_migration(path)
                if version in recorded:
                    if recorded[version] != checksum:
                        raise RuntimeError(
                            f"Migration {version:03d} ({os.path.basename(path)}) was edited after it was "
                            "applied. Restore it and put the change in a new numbered migration.")
                    continue
                cur.execute(sql)
                cur.execute("INSERT INTO schema_migrations (version, name, checksum) VALUES (%s, %s, %s)",
                            (version, name, checksum))
                applied_now.append(version)
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise
        return applied_now

    def migration_status(self) -> List[Dict[str, Any]]:
        """Every known migration with its applied time (None when pending)."""
        if self.backend != "postgresql":
            raise RuntimeError("Migrations are tracked for PostgreSQL only")
        cur = self.conn.cursor()
        cur.execute("SELECT to_regclass('schema_migrations') IS NOT NULL")
        recorded = {}
        if cur.fetchone()[0]:
            cur.execute("SELECT version, applied_at FROM schema_migrations")
            recorded = dict(cur.fetchall())
        self.conn.rollback()  # read-only; end the implicit transaction
        return [{"version": version, "name": name, "file": os.path.relpath(path, os.path.dirname(MIGRATIONS_DIR)),
                 "applied_at": recorded.get(version)} for version, name, path in schema_migrations()]

    def record_failure(self, *, run_id, pipeline_name, input_dataset, batch_size, batches_completed,
                       records_read, stage, error, elapsed_seconds=None) -> None:
        """Log a failed execution in its own transaction (call after rolling back the run).

        Failed runs never get result rows or a SUCCESS status, so reports cannot show
        them as results; experiments still see them in etl_run_failures.
        """
        ph = "%s" if self.backend == "postgresql" else "?"
        message = str(error) or repr(error)
        if len(message) > MAX_ERROR_MESSAGE:
            message = message[:MAX_ERROR_MESSAGE-15] + " ...[truncated]"
        cur = self.conn.cursor()
        cur.execute(
            f"""
            INSERT INTO etl_run_failures (
                run_id, pipeline_name, input_dataset, configured_batch_size, batches_completed,
                records_read, failed_stage, error_type, error_message, elapsed_seconds
            ) VALUES ({", ".join([ph]*10)})
            """,
            (run_id, pipeline_name.lower(), input_dataset or "(none)", batch_size, batches_completed,
             records_read, stage, type(error).__name__, message,
             None if elapsed_seconds is None else round(float(elapsed_seconds), 4)),
        )
        self.conn.commit()

    def write_run(self, *, run_id, pipeline_name, executed_at, batch_size,
                  num_batches, total_records, malformed_record_count,
                  batch_meta, results, config):
        """Store native final outputs and batch accounting in one transaction."""
        if num_batches < 1 or [batch["batch_id"] for batch in batch_meta] != list(range(1, num_batches+1)):
            raise ValueError("Batch IDs must be consecutive from 1 through K")
        for batch in batch_meta:
            size = batch["batch_size"]
            if not 0 < size <= batch_size or not 0 <= batch["malformed_count"] <= size:
                raise ValueError("Invalid batch size or malformed count")
            if batch["batch_id"] < num_batches and size != batch_size:
                raise ValueError("Only the final batch may be partial")
        if config.get("result_scope") != "FINAL" or config.get("result_batch_id") != num_batches:
            raise ValueError("Final results must cover batches 1 through K and be stored at batch K")
        if len(batch_meta) != num_batches or total_records != sum(b["batch_size"] for b in batch_meta):
            raise ValueError("Batch totals do not reconcile")
        if malformed_record_count != sum(b["malformed_count"] for b in batch_meta):
            raise ValueError("Malformed totals do not reconcile")
        validate_results(results, total_records-malformed_record_count)
        self.save_run_metadata(run_id, pipeline_name,
            ", ".join(item["name"] for item in config["sources"]), batch_size, num_batches,
            total_records, total_records-malformed_record_count, malformed_record_count, 0, executed_at)
        ph = "%s" if self.backend == "postgresql" else "?"
        self.conn.cursor().execute(f"UPDATE etl_run_metadata SET status='FINALIZING', config={ph} WHERE run_id={ph}",
                                   (json.dumps(config), run_id))
        for b in batch_meta:
            self.save_batch_metadata(run_id, pipeline_name, b["batch_id"], b["batch_size"],
                b["batch_size"]-b["malformed_count"], b["malformed_count"], b["runtime_seconds"], executed_at)
        for query, fields in RESULT_COLUMNS.items():
            rows = [tuple(row[field] for field in fields) for row in results[query]]
            getattr(self, "save_"+query+"_results")(run_id, pipeline_name, num_batches, rows, executed_at)

    def save_runtime(self, run_id, runtime):
        """Record the measured runtime; this is the only step that makes a run SUCCESS."""
        ph = "%s" if self.backend == "postgresql" else "?"
        cur = self.conn.cursor()
        cur.execute(f"UPDATE etl_run_metadata SET runtime_seconds={ph}, status='{REPORTABLE_STATUS}' "
                    f"WHERE run_id={ph} AND status='FINALIZING'", (runtime, run_id))
        if cur.rowcount != 1:
            raise RuntimeError(f"Run {run_id} is not awaiting its runtime (expected one FINALIZING run)")

    def save_run_metadata(
        self,
        run_id: str,
        pipeline_name: str,
        input_dataset: str,
        configured_batch_size: int,
        total_batches: int,
        total_records_processed: int,
        valid_records_count: int,
        malformed_record_count: int,
        runtime_seconds: float,
        executed_at: Optional[str] = None,
    ) -> float:
        """
        Computes `avg_batch_size = total_records_processed / total_batches`
        per specification Page 3 and inserts run-level execution metadata.
        """
        if total_batches <= 0:
            raise ValueError("total_batches must be >= 1 (number of non-empty batches)")
        avg_batch_size = total_records_processed / float(total_batches)
        ts = executed_at or datetime.datetime.now(datetime.timezone.utc).isoformat()

        cur = self.conn.cursor()
        params = (
            run_id,
            pipeline_name.lower(),
            input_dataset,
            configured_batch_size,
            total_batches,
            total_records_processed,
            valid_records_count,
            malformed_record_count,
            avg_batch_size,
            round(runtime_seconds, 4),
            ts,
        )
        if self.backend == "postgresql":
            cur.execute(
                """
                INSERT INTO etl_run_metadata (
                    run_id, pipeline_name, input_dataset, configured_batch_size,
                    total_batches, total_records_processed, valid_records_count,
                    malformed_record_count, avg_batch_size, runtime_seconds, executed_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (run_id) DO UPDATE SET
                    total_batches = EXCLUDED.total_batches,
                    total_records_processed = EXCLUDED.total_records_processed,
                    valid_records_count = EXCLUDED.valid_records_count,
                    malformed_record_count = EXCLUDED.malformed_record_count,
                    avg_batch_size = EXCLUDED.avg_batch_size,
                    runtime_seconds = EXCLUDED.runtime_seconds;
                """,
                params,
            )
        else:
            cur.execute(
                """
                INSERT OR REPLACE INTO etl_run_metadata (
                    run_id, pipeline_name, input_dataset, configured_batch_size,
                    total_batches, total_records_processed, valid_records_count,
                    malformed_record_count, avg_batch_size, runtime_seconds, executed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                params,
            )
        return avg_batch_size

    def save_batch_metadata(
        self,
        run_id: str,
        pipeline_name: str,
        batch_id: int,
        batch_size: int,
        valid_records: int,
        malformed_records: int,
        batch_runtime_seconds: float,
        executed_at: Optional[str] = None,
    ) -> None:
        """Inserts per-batch metadata (`batch_id` begins from 1 and increases sequentially)."""
        ts = executed_at or datetime.datetime.now(datetime.timezone.utc).isoformat()
        cur = self.conn.cursor()
        params = (
            run_id,
            pipeline_name.lower(),
            batch_id,
            batch_size,
            valid_records,
            malformed_records,
            round(batch_runtime_seconds, 4),
            ts,
        )
        if self.backend == "postgresql":
            cur.execute(
                """
                INSERT INTO etl_batch_metadata (
                    run_id, pipeline_name, batch_id, batch_size,
                    valid_records, malformed_records, batch_runtime_seconds, executed_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (run_id, batch_id) DO NOTHING;
                """,
                params,
            )
        else:
            cur.execute(
                """
                INSERT OR REPLACE INTO etl_batch_metadata (
                    run_id, pipeline_name, batch_id, batch_size,
                    valid_records, malformed_records, batch_runtime_seconds, executed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                """,
                params,
            )

    def save_q1_results(
        self,
        run_id: str,
        pipeline_name: str,
        batch_id: int,
        rows: Iterable[Tuple[str, int, int, int]],
        executed_at: Optional[str] = None,
    ) -> int:
        """
        Loads Query 1 (Daily Traffic Summary) aggregated rows into `q1_daily_traffic_summary`.
        Each tuple in `rows`: `(log_date, status_code, request_count, total_bytes)`.
        """
        ts = executed_at or datetime.datetime.now(datetime.timezone.utc).isoformat()
        p_name = pipeline_name.lower()
        payload = [
            (run_id, p_name, batch_id, ts, str(r[0]), int(r[1]), int(r[2]), int(r[3]))
            for r in rows
        ]
        if not payload:
            return 0

        cur = self.conn.cursor()
        if self.backend == "postgresql":
            execute_values(
                cur,
                """
                INSERT INTO q1_daily_traffic_summary (
                    run_id, pipeline_name, batch_id, executed_at,
                    log_date, status_code, request_count, total_bytes
                ) VALUES %s;
                """,
                payload,
            )
        else:
            cur.executemany(
                """
                INSERT OR REPLACE INTO q1_daily_traffic_summary (
                    run_id, pipeline_name, batch_id, executed_at,
                    log_date, status_code, request_count, total_bytes
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                """,
                payload,
            )
        return len(payload)

    def save_q2_results(
        self,
        run_id: str,
        pipeline_name: str,
        batch_id: int,
        rows: Iterable[Tuple[str, int, int, int]],
        executed_at: Optional[str] = None,
    ) -> int:
        """
        Loads Query 2 (Top 20 Requested Resources) aggregated rows into `q2_top_requested_resources`.
        Each tuple in `rows`: `(resource_path, request_count, total_bytes, distinct_host_count)`.
        """
        ts = executed_at or datetime.datetime.now(datetime.timezone.utc).isoformat()
        p_name = pipeline_name.lower()
        payload = [
            (run_id, p_name, batch_id, ts, str(r[0]), int(r[1]), int(r[2]), int(r[3]))
            for r in rows
        ]
        if not payload:
            return 0

        cur = self.conn.cursor()
        if self.backend == "postgresql":
            execute_values(
                cur,
                """
                INSERT INTO q2_top_requested_resources (
                    run_id, pipeline_name, batch_id, executed_at,
                    resource_path, request_count, total_bytes, distinct_host_count
                ) VALUES %s;
                """,
                payload,
            )
        else:
            cur.executemany(
                """
                INSERT OR REPLACE INTO q2_top_requested_resources (
                    run_id, pipeline_name, batch_id, executed_at,
                    resource_path, request_count, total_bytes, distinct_host_count
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                """,
                payload,
            )
        return len(payload)

    def save_q3_results(
        self,
        run_id: str,
        pipeline_name: str,
        batch_id: int,
        rows: Iterable[Tuple[str, int, int, int, float, int]],
        executed_at: Optional[str] = None,
    ) -> int:
        """
        Loads Query 3 (Hourly Error Analysis) aggregated rows into `q3_hourly_error_analysis`.
        Each tuple in `rows`: `(log_date, log_hour, error_request_count, total_request_count, error_rate, distinct_error_hosts)`.
        """
        ts = executed_at or datetime.datetime.now(datetime.timezone.utc).isoformat()
        p_name = pipeline_name.lower()
        payload = [
            (
                run_id,
                p_name,
                batch_id,
                ts,
                str(r[0]),
                int(r[1]),
                int(r[2]),
                int(r[3]),
                float(r[4]),
                int(r[5]),
            )
            for r in rows
        ]
        if not payload:
            return 0

        cur = self.conn.cursor()
        if self.backend == "postgresql":
            execute_values(
                cur,
                """
                INSERT INTO q3_hourly_error_analysis (
                    run_id, pipeline_name, batch_id, executed_at,
                    log_date, log_hour, error_request_count, total_request_count,
                    error_rate, distinct_error_hosts
                ) VALUES %s;
                """,
                payload,
            )
        else:
            cur.executemany(
                """
                INSERT OR REPLACE INTO q3_hourly_error_analysis (
                    run_id, pipeline_name, batch_id, executed_at,
                    log_date, log_hour, error_request_count, total_request_count,
                    error_rate, distinct_error_hosts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                payload,
            )
        return len(payload)

    def commit(self) -> None:
        """Commits all stored results and metadata before stopping timer `t_end`."""
        self.conn.commit()

    def close(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None


if __name__ == "__main__":
    # Prefer `python -m db.migrate`, which also shows migration status.
    parser = argparse.ArgumentParser(description="Initialize the PostgreSQL results schema.")
    parser.add_argument("--pg-dsn", default=None, help="PostgreSQL connection DSN")
    args = parser.parse_args()
    loader = RelationalResultLoader(pg_dsn=args.pg_dsn)
    try:
        loader.init_schema()
        print(f"Initialized schema using {loader.backend}")
    finally:
        loader.close()
