INSERT OVERWRITE TABLE q3
SELECT log_date, log_hour, SUM(errors), SUM(requests),
       CAST(SUM(errors) AS DOUBLE) / SUM(requests),
       SUM(CASE WHEN errors > 0 THEN 1 ELSE 0 END)
FROM (
    SELECT log_date, log_hour, host, COUNT(*) AS requests,
           SUM(CASE WHEN status_code BETWEEN 400 AND 599 THEN 1 ELSE 0 END) AS errors
    FROM parsed_logs WHERE valid
    GROUP BY log_date, log_hour, host
) hourly_hosts
GROUP BY log_date, log_hour;
