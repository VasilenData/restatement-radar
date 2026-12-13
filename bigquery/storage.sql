-- Stored tables in the radar dataset and their size (sandbox lifetime limit: 10 GiB).
-- Views store nothing, so they do not appear here.
SELECT table_id, row_count, size_bytes
FROM radar.__TABLES__
ORDER BY size_bytes DESC;
