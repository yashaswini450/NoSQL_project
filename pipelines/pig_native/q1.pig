-- Q1 Daily Traffic Summary over ALL staged batches:
-- requests and bytes per (log_date, status_code).
outcomes = LOAD '$parsed_batches' USING BinStorage() AS ($outcome_schema);
records = FOREACH (FILTER outcomes BY valid) GENERATE log_date, status_code, bytes_transferred;

day_status = GROUP records BY (log_date, status_code);
q1 = FOREACH day_status GENERATE
    FLATTEN(group) AS (log_date, status_code),
    COUNT_STAR(records) AS request_count,
    SUM(records.bytes_transferred) AS total_bytes;

STORE q1 INTO '$output' USING JsonStorage();
