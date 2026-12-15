-- Units sold / returned, revenue and buyers per product
SELECT stock_code, description,
       sum(quantity) FILTER (WHERE NOT is_cancellation)          AS units_sold,
       -sum(quantity) FILTER (WHERE is_cancellation)             AS units_returned,
       round(sum(amount_gbp), 2)                                 AS net_revenue_gbp,
       count(DISTINCT customer_id) FILTER (WHERE NOT is_guest)   AS buyers
FROM {{ ref('v_sales') }}
WHERE {{ analysable() }}
GROUP BY ALL
ORDER BY net_revenue_gbp DESC
