# Data Dictionary & Dataset Documentation

## 1. Sources

| Item | Primary dataset | Enrichment source |
|---|---|---|
| Name | Online Retail II | Euro foreign exchange reference rates |
| Link | https://www.kaggle.com/datasets/mashlyn/online-retail-ii-uci (mirror of https://archive.ics.uci.edu/dataset/502/online+retail+ii) | https://api.frankfurter.dev/v1 (Frankfurter API, data from the European Central Bank) |
| Owner / publisher | Daqing Chen, London South Bank University; published by the UCI Machine Learning Repository (Kaggle upload by user *mashlyn*) | European Central Bank (rates); Frankfurter (open-source API) |
| Licence / terms | CC BY 4.0 (attribution required, redistribution allowed) | ECB reference rates are free to reuse with attribution; Frankfurter is open source (MIT) and free, no key |
| Accessed | 2026-12-03 (SHA-256 `32569a66f384…` recorded in `data/landing/online_retail/_manifest.json`) | 2026-12-03 |
| Version / period | Kaggle file `online_retail_II.csv` (created 2019-12-02); invoices 2009-12-01 → 2011-12-09 | Daily business-day rates 2009-10-30 → 2011-12-30 |
| Unit of observation | One invoice line (product × invoice) of a UK-based online gift wholesaler | One currency rate per business day |
| Size | 1,067,371 lines, 8 columns, 94.9 MB | 1,118 rows (GBP→USD, GBP→EUR) |

**Known limitations**
- 22.8% of lines have no Customer ID (guest/unregistered sales) → excluded from the customer segmentation, kept for revenue analysis.
- Customers are mostly wholesalers; results do not describe retail consumers.
- 85% of revenue is UK; foreign-country analysis rests on few customers (e.g. Ireland = 3 customers).
- The two UCI sheets overlap (Dec 2010) in the Kaggle CSV → 34k exact duplicates.
- December 2011 is a partial month (to 9 Dec).
- No cost/margin, marketing or demographic data → value = revenue, not profit.
- Prices in GBP; conversions use the ECB daily reference rate, not the rate actually charged.

## 2. Raw schema (source → contract)

| Source column | Target column | Type | Required | Meaning |
|---|---|---|---|---|
| Invoice | invoice_no | string | yes | 6-digit invoice number; prefix `C` = cancellation; `A` = bad-debt adjustment (rejected) |
| StockCode | stock_code | string | yes | 5-digit product code (+ optional letter); service codes like POST, DOT, M, BANK CHARGES |
| Description | description | string | no | Product name |
| Quantity | quantity | integer | yes | Units per line (negative on cancellations) |
| InvoiceDate | invoice_ts | timestamp | yes | Invoice date and time |
| Price | unit_price | decimal | yes | Unit price in GBP |
| Customer ID | customer_id | integer | no | 5-digit customer number |
| Country | country | string | yes | Customer's country |

Lineage columns added at ingestion: `_batch_id` (pipeline run), `_source_file`, `_source_sha256`, `_ingested_at`, `_source_row` (line in source file).

## 3. Data-quality rules (config/data_contract.yml)

| Rule | Severity | Violations (full data) |
|---|---|---|
| type_* / required_* (schema-derived) | reject | 0 |
| invoice_format `^C?\d{6}$` | reject | 6 |
| quantity_non_zero, quantity_range | reject | 0 |
| price_non_negative (0–50,000) | reject | 5 |
| price_positive (> 0) | reject | 6,207 |
| invoice_date_range (2009-12-01 – 2011-12-31) | reject | 0 |
| negative_qty_is_cancellation | reject | 3,457 |
| cancellation_has_negative_qty | reject | 1 |
| customer_id_present | warn | 243,007 |
| customer_id_range | warn | 0 |
| description_present | warn | 4,382 |
| stock_code_format | warn | 6,093 |
| **Quality gate**: reject rate ≤ 5% and ≥ 100 rows per monthly batch | batch fail | max monthly reject rate 1.8% |

Rows violating several rules are counted once in the 6,209 quarantined rows (0.58%).

## 4. Warehouse model (DuckDB `data/warehouse/retail.duckdb`)

### dw.fact_sales — grain: one invoice line (1,027,015 rows)
| Column | Type | Description |
|---|---|---|
| sales_line_id | VARCHAR PK | `<source file>:<source row>`: lineage key back to the source line |
| invoice_no | VARCHAR | Invoice number |
| date_key | INTEGER FK | → dim_date (yyyymmdd) |
| customer_key | INTEGER FK | → dim_customer (0 = guest) |
| product_key | INTEGER FK | → dim_product |
| country_key | INTEGER FK | → dim_country |
| invoice_ts, invoice_hour | TIMESTAMP, SMALLINT | Time of invoice |
| quantity | INTEGER | Units (negative = returned) |
| unit_price_gbp | DOUBLE | Unit price (GBP) |
| amount_gbp / amount_usd / amount_eur | DOUBLE | quantity × price, converted with the ECB rate of the invoice day |
| fx_gbp_usd, fx_gbp_eur | DOUBLE | Rate used (as-of join: weekend → last business day) |
| is_cancellation | BOOLEAN | Invoice starts with `C` |
| is_non_product | BOOLEAN | Postage, fees, manual adjustments, gift vouchers |
| is_outlier | BOOLEAN | \|quantity\| > 5,000 or unit price > £5,000 |
| invoice_month | VARCHAR | Load partition (YYYY-MM) |
| _batch_id, _loaded_at | | Run that loaded the row, load time |

### Dimensions
| Table | Key | Attributes |
|---|---|---|
| dw.dim_date (761) | date_key | full_date, year, quarter, month, month_name, year_month, day, day_of_week, day_name, week_of_year, is_weekend |
| dw.dim_customer (5,940) | customer_key (0 = guest) | customer_id, home_country (most frequent), first/last_purchase_date, is_guest |
| dw.dim_product (4,759) | product_key | stock_code, description (most frequent), product_type (merchandise/service), first/last_sold_date |
| dw.dim_country (43) | country_key | country_name (standardised), region, is_domestic |

### Marts
| Table | Content |
|---|---|
| mart.monthly_sales | gross/returns/net revenue (GBP, USD, EUR), orders, active customers, AOV, cancellation rate per month |
| mart.country_sales / mart.product_sales | revenue, orders, customers per country / product |
| mart.customer_segments | RFM values, cluster, segment, quintile RFM score, run_id, model_version, snapshot_date |
| mart.segment_summary, mart.segmentation_k_selection | segment profile; k-selection metrics |

### Audit (monitoring and lineage)
| Table | Content |
|---|---|
| audit.task_runs | run_id, task, status, start/end, duration, metrics (JSON), error |
| audit.dq_results | per run / layer / batch / rule: failed, total, pass_rate |
| audit.layer_counts | rows per month per layer (raw, quarantine, validated, duplicates_removed, staging, fact) |
