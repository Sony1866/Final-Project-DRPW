-- Singular test: monthly, country and product marts must sum to the same net revenue
-- as the analysable rows of the fact table (no rows lost or double counted).
WITH fact AS (
    SELECT round(sum(amount_gbp), 2) AS revenue
    FROM {{ ref('v_sales') }}
    WHERE {{ analysable() }}
), marts AS (
    SELECT 'monthly_sales' AS mart, round(sum(net_revenue_gbp), 2) AS revenue FROM {{ ref('monthly_sales') }}
    UNION ALL
    SELECT 'country_sales', round(sum(net_revenue_gbp), 2) FROM {{ ref('country_sales') }}
    UNION ALL
    SELECT 'product_sales', round(sum(net_revenue_gbp), 2) FROM {{ ref('product_sales') }}
)
SELECT marts.mart, marts.revenue AS mart_revenue, fact.revenue AS fact_revenue
FROM marts CROSS JOIN fact
WHERE abs(marts.revenue - fact.revenue) > 1.0   -- tolerance for per-group rounding
