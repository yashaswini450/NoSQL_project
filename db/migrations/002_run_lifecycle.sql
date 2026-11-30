-- Migration 002: run lifecycle, failed-run log and reporting indexes.
-- Additive only: no existing table, column or row is dropped or rewritten.

-- A run is reportable only when status = 'SUCCESS'.
--   LEGACY     rows written before run statuses existed
--   FINALIZING results committed, runtime not yet recorded (or the process died there)
--   SUCCESS    results and runtime committed
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'etl_run_metadata_status_check') THEN
        ALTER TABLE etl_run_metadata
            ADD CONSTRAINT etl_run_metadata_status_check
            CHECK (status IN ('LEGACY', 'FINALIZING', 'SUCCESS'));
    END IF;
END
$$;

-- Failed executions are kept separately: they never create result rows, so they can
-- never be mistaken for a successful run, but experiments can still count them.
CREATE TABLE IF NOT EXISTS etl_run_failures (
    failure_id              BIGSERIAL PRIMARY KEY,
    run_id                  VARCHAR(64) NOT NULL,
    pipeline_name           VARCHAR(32) NOT NULL CHECK (pipeline_name IN ('mongodb', 'mapreduce', 'pig', 'hive')),
    input_dataset           TEXT NOT NULL,
    configured_batch_size   INTEGER NOT NULL CHECK (configured_batch_size > 0),
    batches_completed       INTEGER NOT NULL CHECK (batches_completed >= 0),
    records_read            BIGINT NOT NULL CHECK (records_read >= 0),
    failed_stage            TEXT NOT NULL,
    error_type              TEXT NOT NULL,
    error_message           TEXT NOT NULL,
    elapsed_seconds         NUMERIC(12, 4),
    failed_at               TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_failures_pipeline ON etl_run_failures (pipeline_name, failed_at DESC);

-- "Latest successful run for a backend" is the reporter's most common lookup.
CREATE INDEX IF NOT EXISTS idx_runs_pipeline_status
    ON etl_run_metadata (pipeline_name, status, executed_at DESC);

-- Convenience view for graders and ad-hoc SQL: only complete, reportable runs.
CREATE OR REPLACE VIEW etl_successful_runs AS
    SELECT * FROM etl_run_metadata WHERE status = 'SUCCESS';
