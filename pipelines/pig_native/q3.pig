-- Q3 Hourly Error Analysis over ALL staged batches.
-- Errors are status 400-599 inclusive. Every (log_date, log_hour) with a valid
-- request is kept, including hours with zero errors.
-- Stage 1 groups (date, hour, host) globally, so distinct error hosts are exact.
outcomes = LOAD '$parsed_batches' USING BinStorage() AS ($outcome_schema);
records = FOREACH (FILTER outcomes BY valid) GENERATE
    log_date, log_hour, host,
    ((status_code >= 400 AND status_code <= 599) ? 1L : 0L) AS is_error;

hour_host_groups = GROUP records BY (log_date, log_hour, host);
hour_hosts = FOREACH hour_host_groups GENERATE
    FLATTEN(group) AS (log_date, log_hour, host),
    COUNT_STAR(records) AS requests,
    SUM(records.is_error) AS errors;
flagged_hosts = FOREACH hour_hosts GENERATE
    log_date, log_hour, requests, errors,
    (errors > 0L ? 1L : 0L) AS is_error_host;

hour_groups = GROUP flagged_hosts BY (log_date, log_hour);
hour_totals = FOREACH hour_groups GENERATE
    FLATTEN(group) AS (log_date, log_hour),
    SUM(flagged_hosts.errors) AS error_request_count,
    SUM(flagged_hosts.requests) AS total_request_count,
    SUM(flagged_hosts.is_error_host) AS distinct_error_hosts;
q3 = FOREACH hour_totals GENERATE
    log_date, log_hour, error_request_count, total_request_count,
    (double) error_request_count / (double) total_request_count AS error_rate,
    distinct_error_hosts;

STORE q3 INTO '$output' USING JsonStorage();
