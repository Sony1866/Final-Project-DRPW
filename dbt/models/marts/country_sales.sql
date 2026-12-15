-- Revenue, orders and customers per country
SELECT country_name, region,
       round(sum(amount_gbp), 2)                                     AS net_revenue_gbp,
       count(DISTINCT invoice_no) FILTER (WHERE NOT is_cancellation) AS orders,
       count(DISTINCT customer_id) FILTER (WHERE NOT is_guest)       AS customers
FROM {{ ref('v_sales') }}
WHERE {{ analysable() }}
GROUP BY ALL
ORDER BY net_revenue_gbp DESC
