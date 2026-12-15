-- Monthly KPIs: revenue, returns, orders, active customers, AOV, cancellation rate
SELECT year_month,
       round(sum(amount_gbp) FILTER (WHERE NOT is_cancellation), 2)        AS gross_revenue_gbp,
       round(-sum(amount_gbp) FILTER (WHERE is_cancellation), 2)           AS returns_gbp,
       round(sum(amount_gbp), 2)                                          AS net_revenue_gbp,
       round(sum(amount_usd), 2)                                          AS net_revenue_usd,
       round(sum(amount_eur), 2)                                          AS net_revenue_eur,
       count(DISTINCT invoice_no) FILTER (WHERE NOT is_cancellation)      AS orders,
       count(DISTINCT customer_id) FILTER (WHERE NOT is_guest)            AS active_customers,
       round(sum(amount_gbp) FILTER (WHERE NOT is_cancellation)
             / nullif(count(DISTINCT invoice_no) FILTER (WHERE NOT is_cancellation), 0), 2) AS avg_order_value_gbp,
       round(count(DISTINCT invoice_no) FILTER (WHERE is_cancellation)
             / nullif(count(DISTINCT invoice_no), 0), 4)                  AS cancellation_rate
FROM {{ ref('v_sales') }}
WHERE {{ analysable() }}
GROUP BY year_month
ORDER BY year_month
