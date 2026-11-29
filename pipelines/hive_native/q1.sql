INSERT OVERWRITE TABLE q1
SELECT log_date, status_code, COUNT(*), SUM(bytes_transferred)
FROM parsed_logs WHERE valid
GROUP BY log_date, status_code;
