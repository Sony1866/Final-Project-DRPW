# Pipeline Health Report

- Generated: 2026-12-03T09:23:32 UTC (run `manual__2026-12-03T00_00_00_00_00`)
- Status: **HEALTHY**
- Freshness: 0.0 h since last successful load (SLA 26 h)
- Warehouse: 1,027,015 fact rows in 25 monthly partitions; layer reconciliation OK

## Recent runs

| run_id | started | tasks | failed | status |
|---|---|---|---|---|
| manual__2026-12-03T00_00_00_00_00 | 2026-12-03T09:23:13 | 9 | 0 | success |
| demo_recovery_run | 2026-12-03T09:22:30 | 10 | 0 | success |
| demo_failure_run | 2026-12-03T09:22:22 | 3 | 1 | failed |
| manual__20261203T091707_62fe16 | 2026-12-03T09:17:07 | 1 | 0 | success |
| manual__20261203T091627_8050d1 | 2026-12-03T09:16:27 | 10 | 0 | success |
| manual__20261203T091543_a74425 | 2026-12-03T09:15:43 | 10 | 0 | success |
| manual__20261203T091449_5a4060 | 2026-12-03T09:14:49 | 10 | 0 | success |

## Task duration (last success, seconds)

| task | seconds |
|---|---|
| build_marts | 0.53 |
| eda_report | 1.95 |
| health_report | 0.07 |
| ingest_fx | 0.02 |
| ingest_retail | 7.08 |
| load_warehouse | 0.27 |
| segmentation | 7.71 |
| transform | 0.02 |
| validate | 0.01 |
| warehouse_checks | 0.36 |

## Failures (most recent first)

- `demo_failure_run` **validate**: SchemaContractError: missing columns ['Price']; got ['Invoice', 'StockCode', 'Description', 'Quantity', 'InvoiceDate', 'Customer ID', 'Country', '_source_row', '_batch_id', '_source_file', '_source_sha256', '_ingested_at']

## Data-quality rules

| layer | rule | severity | failed | pass rate |
|---|---|---|---|---|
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
