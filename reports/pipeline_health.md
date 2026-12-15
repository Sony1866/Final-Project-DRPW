# Pipeline Health Report

- Generated: 2026-12-03T11:45:04 UTC (run `manual__2026-12-03T00_00_00_00_00`)
- Status: **HEALTHY**
- Freshness: 0.01 h since last successful load (SLA 26 h)
- Warehouse: 1,027,015 fact rows in 25 monthly partitions; layer reconciliation OK

## Recent runs

| run_id | started | tasks | failed | status |
|---|---|---|---|---|
| manual__2026-12-03T00_00_00_00_00 | 2026-12-03T11:44:19 | 9 | 0 | success |
| demo_recovery_run | 2026-12-03T11:43:20 | 10 | 0 | success |
| demo_failure_run | 2026-12-03T11:43:07 | 3 | 1 | failed |
| manual__20261203T114221_70750a | 2026-12-03T11:42:21 | 10 | 0 | success |
| manual__20261203T114057_67e31e | 2026-12-03T11:40:57 | 10 | 0 | success |
| manual__20261203T113935_7131dd | 2026-12-03T11:39:35 | 10 | 0 | success |

## Task duration (last success, seconds)

| task | seconds |
|---|---|
| build_marts | 12.94 |
| eda_report | 3.27 |
| health_report | 0.17 |
| ingest_fx | 0.7 |
| ingest_retail | 12.51 |
| load_warehouse | 0.4 |
| segmentation | 12.63 |
| transform | 0.03 |
| validate | 0.02 |
| warehouse_checks | 0.49 |

## Failures (most recent first)

- `demo_failure_run` **validate**: SchemaContractError: missing columns ['Price']; got ['Invoice', 'StockCode', 'Description', 'Quantity', 'InvoiceDate', 'Customer ID', 'Country', '_source_row', '_batch_id', '_source_file', '_source_sha256', '_ingested_at']

## Data-quality rules

| layer | rule | severity | failed | pass rate |
|---|---|---|---|---|
| dbt | assert_marts_reconcile_with_fact | error | 0 | 100.0000% |
| dbt | assert_monthly_sales_covers_every_month | error | 0 | 100.0000% |
| dbt | not_null_country_sales_country_name | error | 0 | 100.0000% |
| dbt | not_null_country_sales_region | error | 0 | 100.0000% |
| dbt | not_null_monthly_sales_orders | error | 0 | 100.0000% |
| dbt | not_null_monthly_sales_year_month | error | 0 | 100.0000% |
| dbt | not_null_product_sales_stock_code | error | 0 | 100.0000% |
| dbt | not_null_v_sales_sales_line_id | error | 0 | 100.0000% |
| dbt | not_null_v_sales_year_month | error | 0 | 100.0000% |
| dbt | relationships_country_sales_country_name__country_name__source_dw_dim_country_ | error | 0 | 100.0000% |
| dbt | relationships_product_sales_stock_code__stock_code__source_dw_dim_product_ | error | 0 | 100.0000% |
| dbt | source_accepted_values_dw_dim_product_product_type__merchandise__service | error | 0 | 100.0000% |
| dbt | source_not_null_dw_dim_country_country_key | error | 0 | 100.0000% |
| dbt | source_not_null_dw_dim_country_country_name | error | 0 | 100.0000% |
| dbt | source_not_null_dw_dim_customer_customer_key | error | 0 | 100.0000% |
| dbt | source_not_null_dw_dim_date_date_key | error | 0 | 100.0000% |
| dbt | source_not_null_dw_dim_product_product_key | error | 0 | 100.0000% |
| dbt | source_not_null_dw_dim_product_stock_code | error | 0 | 100.0000% |
| dbt | source_not_null_dw_fact_sales_amount_eur | error | 0 | 100.0000% |
| dbt | source_not_null_dw_fact_sales_amount_usd | error | 0 | 100.0000% |
| dbt | source_not_null_dw_fact_sales_country_key | error | 0 | 100.0000% |
| dbt | source_not_null_dw_fact_sales_customer_key | error | 0 | 100.0000% |
| dbt | source_not_null_dw_fact_sales_date_key | error | 0 | 100.0000% |
| dbt | source_not_null_dw_fact_sales_product_key | error | 0 | 100.0000% |
| dbt | source_not_null_dw_fact_sales_sales_line_id | error | 0 | 100.0000% |
| dbt | source_relationships_dw_fact_sales_country_key__country_key__source_dw_dim_country_ | error | 0 | 100.0000% |
| dbt | source_relationships_dw_fact_sales_customer_key__customer_key__source_dw_dim_customer_ | error | 0 | 100.0000% |
| dbt | source_relationships_dw_fact_sales_date_key__date_key__source_dw_dim_date_ | error | 0 | 100.0000% |
| dbt | source_relationships_dw_fact_sales_product_key__product_key__source_dw_dim_product_ | error | 0 | 100.0000% |
| dbt | source_unique_dw_dim_country_country_key | error | 0 | 100.0000% |
| dbt | source_unique_dw_dim_country_country_name | error | 0 | 100.0000% |
| dbt | source_unique_dw_dim_customer_customer_id | error | 0 | 100.0000% |
| dbt | source_unique_dw_dim_customer_customer_key | error | 0 | 100.0000% |
| dbt | source_unique_dw_dim_date_date_key | error | 0 | 100.0000% |
| dbt | source_unique_dw_dim_product_product_key | error | 0 | 100.0000% |
| dbt | source_unique_dw_dim_product_stock_code | error | 0 | 100.0000% |
| dbt | source_unique_dw_fact_sales_sales_line_id | error | 0 | 100.0000% |
| dbt | unique_country_sales_country_name | error | 0 | 100.0000% |
| dbt | unique_monthly_sales_year_month | error | 0 | 100.0000% |
| dbt | unique_product_sales_stock_code | error | 0 | 100.0000% |
| dbt | unique_v_sales_sales_line_id | error | 0 | 100.0000% |
| dbt | value_between_monthly_sales_cancellation_rate__1__0 | error | 0 | 100.0000% |
| dbt | value_between_monthly_sales_gross_revenue_gbp__1_0e12__0 | error | 0 | 100.0000% |
| dbt | value_between_monthly_sales_orders__1000000__0 | error | 0 | 100.0000% |
| validated | cancellation_has_negative_qty | reject | 1 | 99.9999% |
| validated | customer_id_present | warn | 243,007 | 77.2331% |
| validated | customer_id_range | warn | 0 | 100.0000% |
| validated | description_present | warn | 4,382 | 99.5895% |
| validated | invoice_date_range | reject | 0 | 100.0000% |
| validated | invoice_format | reject | 6 | 99.9994% |
| validated | negative_qty_is_cancellation | reject | 3,457 | 99.6761% |
| validated | price_non_negative | reject | 5 | 99.9995% |
| validated | price_positive | reject | 6,207 | 99.4185% |
| validated | quantity_non_zero | reject | 0 | 100.0000% |
| validated | quantity_range | reject | 0 | 100.0000% |
| validated | required_country | reject | 0 | 100.0000% |
| validated | required_invoice_no | reject | 0 | 100.0000% |
| validated | required_invoice_ts | reject | 0 | 100.0000% |
| validated | required_quantity | reject | 0 | 100.0000% |
| validated | required_stock_code | reject | 0 | 100.0000% |
| validated | required_unit_price | reject | 0 | 100.0000% |
| validated | stock_code_format | warn | 6,093 | 99.4292% |
| validated | type_country | reject | 0 | 100.0000% |
| validated | type_customer_id | reject | 0 | 100.0000% |
| validated | type_description | reject | 0 | 100.0000% |
| validated | type_invoice_no | reject | 0 | 100.0000% |
| validated | type_invoice_ts | reject | 0 | 100.0000% |
| validated | type_quantity | reject | 0 | 100.0000% |
| validated | type_stock_code | reject | 0 | 100.0000% |
| validated | type_unit_price | reject | 0 | 100.0000% |
| warehouse | amount_consistency | error | 0 | 100.0000% |
| warehouse | cancellation_sign | error | 0 | 100.0000% |
| warehouse | dim_customer_unique_id | error | 0 | 100.0000% |
| warehouse | dim_product_unique_code | error | 0 | 100.0000% |
| warehouse | fact_pk_unique | error | 0 | 100.0000% |
| warehouse | fk_country | error | 0 | 100.0000% |
| warehouse | fk_customer | error | 0 | 100.0000% |
| warehouse | fk_date | error | 0 | 100.0000% |
| warehouse | fk_product | error | 0 | 100.0000% |
| warehouse | fx_coverage | error | 0 | 100.0000% |
| warehouse | no_month_gaps | error | 0 | 100.0000% |
| warehouse | staging_fact_reconciliation | error | 0 | 100.0000% |

## Layer reconciliation per month

| month | raw | quarantine | validated | dups removed | staging | fact | balanced |
|---|---|---|---|---|---|---|---|
| 2009-12 | 45,228 | 256 | 44,972 | 506 | 44,466 | 44,466 | yes |
| 2010-01 | 31,555 | 231 | 31,324 | 321 | 31,003 | 31,003 | yes |
| 2010-02 | 29,388 | 532 | 28,856 | 330 | 28,526 | 28,526 | yes |
| 2010-03 | 41,511 | 303 | 41,208 | 526 | 40,682 | 40,682 | yes |
| 2010-04 | 34,057 | 163 | 33,894 | 410 | 33,484 | 33,484 | yes |
| 2010-05 | 35,323 | 545 | 34,778 | 414 | 34,364 | 34,364 | yes |
| 2010-06 | 39,983 | 290 | 39,693 | 512 | 39,181 | 39,181 | yes |
| 2010-07 | 33,383 | 146 | 33,237 | 391 | 32,846 | 32,846 | yes |
| 2010-08 | 33,306 | 260 | 33,046 | 366 | 32,680 | 32,680 | yes |
| 2010-09 | 42,091 | 170 | 41,921 | 484 | 41,437 | 41,437 | yes |
| 2010-10 | 59,098 | 260 | 58,838 | 848 | 57,990 | 57,990 | yes |
| 2010-11 | 78,015 | 357 | 77,658 | 1,431 | 76,227 | 76,227 | yes |
| 2010-12 | 65,004 | 451 | 64,553 | 22,843 | 41,710 | 41,710 | yes |
| 2011-01 | 35,147 | 140 | 35,007 | 247 | 34,760 | 34,760 | yes |
| 2011-02 | 27,707 | 127 | 27,580 | 228 | 27,352 | 27,352 | yes |
| 2011-03 | 36,748 | 246 | 36,502 | 309 | 36,193 | 36,193 | yes |
| 2011-04 | 29,916 | 261 | 29,655 | 215 | 29,440 | 29,440 | yes |
| 2011-05 | 37,030 | 245 | 36,785 | 247 | 36,538 | 36,538 | yes |
| 2011-06 | 36,874 | 186 | 36,688 | 263 | 36,425 | 36,425 | yes |
| 2011-07 | 39,518 | 188 | 39,330 | 251 | 39,079 | 39,079 | yes |
| 2011-08 | 35,284 | 134 | 35,150 | 220 | 34,930 | 34,930 | yes |
| 2011-09 | 50,226 | 160 | 50,066 | 365 | 49,701 | 49,701 | yes |
| 2011-10 | 60,742 | 238 | 60,504 | 773 | 59,731 | 59,731 | yes |
| 2011-11 | 84,711 | 266 | 84,445 | 1,368 | 83,077 | 83,077 | yes |
| 2011-12 | 25,526 | 54 | 25,472 | 279 | 25,193 | 25,193 | yes |
