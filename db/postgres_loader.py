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
import json
import datetime
import os
import sqlite3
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
            with open(SCHEMA_SQL_PATH, "r", encoding="utf-8") as f:
                cur.execute(f.read())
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
                """
            )
        if self.backend != "postgresql":
            columns = {row[1] for row in cur.execute("PRAGMA table_info(etl_run_metadata)")}
            if "status" not in columns:
                cur.execute("ALTER TABLE etl_run_metadata ADD COLUMN status TEXT DEFAULT 'LEGACY'")
            if "config" not in columns:
                cur.execute("ALTER TABLE etl_run_metadata ADD COLUMN config TEXT DEFAULT '{}'")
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
        self.save_run_metadata(run_id, pipeline_name,
            ", ".join(item["name"] for item in config["sources"]), batch_size, num_batches,
            total_records, total_records-malformed_record_count, malformed_record_count, 0, executed_at)
        ph = "%s" if self.backend == "postgresql" else "?"
        self.conn.cursor().execute(f"UPDATE etl_run_metadata SET status='FINALIZING', config={ph} WHERE run_id={ph}",
                                   (json.dumps(config), run_id))
        for b in batch_meta:
            self.save_batch_metadata(run_id, pipeline_name, b["batch_id"], b["batch_size"],
                b["batch_size"]-b["malformed_count"], b["malformed_count"], b["runtime_seconds"], executed_at)
        columns = {
            "q1": ("log_date", "status_code", "request_count", "total_bytes"),
            "q2": ("resource_path", "request_count", "total_bytes", "distinct_host_count"),
            "q3": ("log_date", "log_hour", "error_request_count", "total_request_count", "error_rate", "distinct_error_hosts")}
        for query, fields in columns.items():
            rows = [tuple(row[field] for field in fields) for row in results[query]]
            getattr(self, "save_"+query+"_results")(run_id, pipeline_name, num_batches, rows, executed_at)

    def save_runtime(self, run_id, runtime):
        ph = "%s" if self.backend == "postgresql" else "?"
        self.conn.cursor().execute(f"UPDATE etl_run_metadata SET runtime_seconds={ph}, status='SUCCESS' WHERE run_id={ph}",
                                   (runtime, run_id))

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
    parser = argparse.ArgumentParser(description="Initialize the PostgreSQL results schema.")
    parser.add_argument("--pg-dsn", default=None, help="PostgreSQL connection DSN")
    args = parser.parse_args()
    loader = RelationalResultLoader(pg_dsn=args.pg_dsn)
    try:
        loader.init_schema()
        print(f"Initialized schema using {loader.backend}")
    finally:
        loader.close()
