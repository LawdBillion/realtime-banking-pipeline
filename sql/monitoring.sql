-- Portable SQL (PostgreSQL + SQLite) over the serving database. Run: rtp sql
-- name: pipeline totals
SELECT (SELECT COUNT(*) FROM transactions) AS validated,
       (SELECT COUNT(*) FROM failed_events WHERE status IN ('PENDING','PARKED')) AS failed_open,
       (SELECT COUNT(*) FROM failed_events WHERE status = 'RESOLVED') AS failed_resolved,
       (SELECT COUNT(*) FROM batch_metrics) AS batches;

-- name: failed events by status, class and reason
SELECT status, error_class, reasons, COUNT(*) AS events FROM failed_events GROUP BY status, error_class, reasons ORDER BY status, events DESC;

-- name: error rate per batch (ordinary batches only)
SELECT batch_key, rows_in, rows_failed, rows_duplicate, rows_late, error_rate, throughput_eps, latency_p95_s
FROM batch_metrics WHERE is_retry = false ORDER BY processed_at;

-- name: volume and value by transaction type
SELECT transaction_type, COUNT(*) AS txns, CAST(SUM(amount) AS NUMERIC(18,2)) AS value FROM transactions GROUP BY transaction_type ORDER BY txns DESC;

-- name: schema versions seen (schema evolution in the wild)
SELECT schema_version, COUNT(*) AS txns FROM transactions GROUP BY schema_version ORDER BY schema_version;

-- name: late-arriving transactions by channel
SELECT channel, SUM(CASE WHEN is_late THEN 1 ELSE 0 END) AS late_txns, COUNT(*) AS txns FROM transactions GROUP BY channel ORDER BY late_txns DESC;

