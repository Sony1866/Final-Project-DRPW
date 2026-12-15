# Architecture

![architecture](architecture.png)

## Design choice: batch, medallion-style layers, single-node analytical DB

| Decision | Alternatives considered | Why |
|---|---|---|
| **Batch** processing, incremental by invoice month | streaming (Kafka/Spark Streaming) | The source is a static, periodically published file; the business question (segmentation) is answered at most daily. Streaming adds cost without value. Monthly partitions give natural incremental units. |
| **Parquet layers** landing → raw → validated/quarantine → staging | load CSV straight into the DB | Each layer can be inspected and replayed; the raw layer keeps source values untouched for audits; quarantine keeps rejected rows with reasons. |
| **DuckDB** warehouse | PostgreSQL, BigQuery | 1M rows fit easily in a single-node columnar engine; no server to operate; reads Parquet natively; SQL star schema identical to a server DWH. |
| **Airflow** (LocalExecutor) | cron, Prefect, Dagster | Required by the course; mature retry/backoff, callbacks, UI, manual trigger with params. |
| **Data contract in YAML** | hard-coded checks, Great Expectations | Readable by non-programmers, versioned in Git, small dependency footprint; rules are unit-tested. |

## Data flow

1. **ingest_retail**: download the Kaggle file (Kaggle API, UCI fallback); skip if the landing file and manifest exist; split by invoice month; write only months after the `ingested_until` watermark to `raw/online_retail/invoice_month=YYYY-MM/` (atomic overwrite).
2. **ingest_fx**: page through the Frankfurter API one year at a time, with timeout, retry and exponential backoff, `Retry-After` on HTTP 429, and a client-side rate limit. Upsert on (date, currency), with the `last_date` watermark. If the API is down and a cache exists, the task degrades gracefully and sends a WARNING alert.
3. **validate**: for every *pending* month (raw months after `loaded_until`), check the schema (schema drift raises an error), coerce types, apply rules, write `validated/` and `quarantine/` (with `_reject_reasons`), record DQ results and enforce the batch quality gate.
4. **transform**: de-duplicate, standardise, add flags, compute amounts, run the FX as-of join, and write `staging/`.
5. **load_warehouse**: delete+insert staging and fact rows per month, upsert dimensions (SCD1 with stable keys), then advance the `loaded_until` watermark. The watermark moves only on success, which is the recovery mechanism.
6. **warehouse_checks**: 12 post-load SQL tests (PK uniqueness, FKs, reconciliation, FX coverage, month gaps …). Any failure fails the run.
7. **build_marts**: `dbt build` of the dbt project in `dbt/` (star-schema tables declared as sources; `dw.v_sales` view and `mart.*` tables as models; source, schema and singular tests). A failing dbt test skips the downstream models and fails the task; every test result is written to `audit.dq_results` (layer `dbt`).
8. **segmentation**, **eda_report**: analytical outputs, all stamped with the run_id.
9. **health_report**: freshness, volume anomalies, layer reconciliation, DQ pass rates → `reports/pipeline_health.md`, plus a WARNING alert on issues.

## Idempotency summary

| Layer | Mechanism |
|---|---|
| landing | download skipped when the file and its SHA-256 manifest exist; a changed SHA triggers a full re-ingest |
| raw / validated / quarantine / staging | one Parquet file per month, written to tmp and then renamed (atomic overwrite) |
| FX raw | upsert on natural key |
| staging table, fact | `DELETE … WHERE invoice_month IN (batch)` followed by `INSERT` |
| dimensions | insert new natural keys with max(key)+n, update attributes (SCD1) |
| marts (dbt) / segments | dbt `table`/`view` materialisation (full rebuild) / `CREATE OR REPLACE` |
| watermarks | JSON file written atomically; `loaded_until` advances only after a successful load |

## Failure handling

* Airflow: 2 retries with exponential backoff and `on_retry_callback` / `on_failure_callback` alerts.
* Each step is wrapped by `@tracked`, which writes `audit.task_runs` and sends an ERROR alert to `logs/alerts.jsonl`, Telegram Bot (`TELEGRAM_BOT_TOKEN` + `TELEGRAM_CHAT_ID`), and/or the optional webhook (`ALERT_WEBHOOK_URL`). Inside Airflow, `on_retry_callback` / `on_failure_callback` owns alerting to avoid duplicate alerts on retries.
* Demonstrated scenario: schema drift in one monthly batch (`scripts/demo_failure.py`, output in `reports/failure_demo.log`).
