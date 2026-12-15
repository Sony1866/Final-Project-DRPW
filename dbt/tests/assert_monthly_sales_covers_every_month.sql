-- Singular test: every invoice month present in the fact table has a row in monthly_sales.
SELECT DISTINCT year_month
FROM {{ ref('v_sales') }}
WHERE {{ analysable() }}
EXCEPT
SELECT year_month FROM {{ ref('monthly_sales') }}
