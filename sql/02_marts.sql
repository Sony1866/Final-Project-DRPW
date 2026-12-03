-- Analytical marts built from the star schema (full rebuild = idempotent)
CREATE OR REPLACE VIEW dw.v_sales AS
SELECT f.*, d.full_date, d.year, d.month, d.year_month, d.day_name, d.day_of_week, d.is_weekend,
       c.customer_id, c.is_guest, p.stock_code, p.description, p.product_type,
       co.country_name, co.region, co.is_domestic
FROM dw.fact_sales f
JOIN dw.dim_date d     USING (date_key)
JOIN dw.dim_customer c USING (customer_key)
JOIN dw.dim_product p  USING (product_key)
JOIN dw.dim_country co USING (country_key);

-- "analysable" sales = merchandise lines that are not extreme outliers
CREATE OR REPLACE TABLE mart.monthly_sales AS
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
FROM dw.v_sales
WHERE product_type = 'merchandise' AND NOT is_outlier
GROUP BY year_month
ORDER BY year_month;

CREATE OR REPLACE TABLE mart.country_sales AS
SELECT country_name, region,
       round(sum(amount_gbp), 2)                                AS net_revenue_gbp,
       count(DISTINCT invoice_no) FILTER (WHERE NOT is_cancellation) AS orders,
       count(DISTINCT customer_id) FILTER (WHERE NOT is_guest)  AS customers
FROM dw.v_sales
WHERE product_type = 'merchandise' AND NOT is_outlier
GROUP BY ALL
ORDER BY net_revenue_gbp DESC;

CREATE OR REPLACE TABLE mart.product_sales AS
SELECT stock_code, description,
       sum(quantity) FILTER (WHERE NOT is_cancellation)          AS units_sold,
       -sum(quantity) FILTER (WHERE is_cancellation)             AS units_returned,
       round(sum(amount_gbp), 2)                                 AS net_revenue_gbp,
       count(DISTINCT customer_id) FILTER (WHERE NOT is_guest)   AS buyers
FROM dw.v_sales
WHERE product_type = 'merchandise' AND NOT is_outlier
GROUP BY ALL
ORDER BY net_revenue_gbp DESC;
