WITH delivery_buckets AS (
    SELECT
        DATE_TRUNC(
            'second',
            delivered_at
        ) AS delivery_second,

        COUNT(*) AS delivered_count

    FROM notifications

    WHERE client_id = :'run_id'
      AND status = 'delivered'
      AND delivered_at IS NOT NULL

    GROUP BY 1
)

SELECT
    delivery_second,
    delivered_count

FROM delivery_buckets

ORDER BY delivery_second;