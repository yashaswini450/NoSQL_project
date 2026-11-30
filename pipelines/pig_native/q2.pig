-- Q2 Top Requested Resources over ALL staged batches.
-- Stage 1 deduplicates (resource, host) pairs globally, so distinct hosts are exact.
-- Stage 2 totals every resource; only then are the global top 20 selected
-- (request_count descending, ties by resource_path ascending).
outcomes = LOAD '$parsed_batches' USING BinStorage() AS ($outcome_schema);
records = FOREACH (FILTER outcomes BY valid) GENERATE resource_path, host, bytes_transferred;

resource_host_groups = GROUP records BY (resource_path, host);
resource_hosts = FOREACH resource_host_groups GENERATE
    FLATTEN(group) AS (resource_path, host),
    COUNT_STAR(records) AS requests,
    SUM(records.bytes_transferred) AS bytes;

resource_groups = GROUP resource_hosts BY resource_path;
resources = FOREACH resource_groups GENERATE
    group AS resource_path,
    SUM(resource_hosts.requests) AS request_count,
    SUM(resource_hosts.bytes) AS total_bytes,
    COUNT_STAR(resource_hosts) AS distinct_host_count;

ranked = ORDER resources BY request_count DESC, resource_path ASC;
top_resources = LIMIT ranked 20;

STORE top_resources INTO '$output' USING JsonStorage();
