-- Bytes processed, slot time and elapsed time for this session's jobs (EU dataset).
SELECT
  job_id,
  parent_job_id,
  statement_type,
  destination_table.table_id AS destination,
  total_bytes_processed,
  total_bytes_billed,
  total_slot_ms,
  TIMESTAMP_DIFF(end_time, start_time, MILLISECOND) AS elapsed_ms,
  cache_hit,
  state,
  error_result.message AS error
FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 3 HOUR)
ORDER BY creation_time;
