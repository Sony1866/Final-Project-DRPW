-- Denormalised sales view: fact joined to every dimension (input of the marts,
-- the EDA and the RFM segmentation).
SELECT f.*,
       d.full_date, d.year, d.month, d.year_month, d.day_name, d.day_of_week, d.is_weekend,
       c.customer_id, c.is_guest,
       p.stock_code, p.description, p.product_type,
       co.country_name, co.region, co.is_domestic
FROM {{ source('dw', 'fact_sales') }} f
JOIN {{ source('dw', 'dim_date') }} d      USING (date_key)
JOIN {{ source('dw', 'dim_customer') }} c  USING (customer_key)
JOIN {{ source('dw', 'dim_product') }} p   USING (product_key)
JOIN {{ source('dw', 'dim_country') }} co  USING (country_key)
