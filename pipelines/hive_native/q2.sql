INSERT OVERWRITE TABLE q2
SELECT resource_path, SUM(requests) AS request_count, SUM(bytes) AS total_bytes,
       COUNT(*) AS distinct_host_count
FROM (
    SELECT resource_path, host, COUNT(*) AS requests, SUM(bytes_transferred) AS bytes
    FROM parsed_logs WHERE valid
    GROUP BY resource_path, host
) resource_hosts
GROUP BY resource_path
ORDER BY request_count DESC, resource_path ASC
LIMIT 20;
