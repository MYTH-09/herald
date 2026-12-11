SELECT
    COUNT(*) AS total_notifications,

    COUNT(*) FILTER (
        WHERE status = 'delivered'
    ) AS delivered,

    COUNT(*) FILTER (
        WHERE status = 'dead'
    ) AS dead,

    ROUND(
        AVG(
            EXTRACT(EPOCH FROM (
                delivered_at - created_at
            )) * 1000
        )::numeric,
        2
    ) AS avg_latency_ms,

    ROUND(
        PERCENTILE_CONT(0.50) WITHIN GROUP (
            ORDER BY EXTRACT(EPOCH FROM (
                delivered_at - created_at
            )) * 1000
        )::numeric,
        2
    ) AS p50_latency_ms,

    ROUND(
        PERCENTILE_CONT(0.95) WITHIN GROUP (
            ORDER BY EXTRACT(EPOCH FROM (
                delivered_at - created_at
            )) * 1000
        )::numeric,
        2
    ) AS p95_latency_ms,

    ROUND(
        PERCENTILE_CONT(0.99) WITHIN GROUP (
            ORDER BY EXTRACT(EPOCH FROM (
                delivered_at - created_at
            )) * 1000
        )::numeric,
        2
    ) AS p99_latency_ms

FROM notifications

WHERE client_id = :'run_id';