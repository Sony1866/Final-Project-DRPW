-- Audit / monitoring tables (pipeline health, data quality results, lineage counts)
CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS audit.task_runs (
    run_id      VARCHAR,
    task        VARCHAR,
    status      VARCHAR,          -- success | failed
    started_at  TIMESTAMP,
    ended_at    TIMESTAMP,
    duration_s  DOUBLE,
    metrics     JSON,
    error       VARCHAR
);

CREATE TABLE IF NOT EXISTS audit.dq_results (
    run_id      VARCHAR,
    checked_at  TIMESTAMP,
    layer       VARCHAR,          -- validated | warehouse
    batch       VARCHAR,          -- invoice_month or 'all'
    rule        VARCHAR,
    severity    VARCHAR,          -- reject | warn | error
    failed      BIGINT,
    total       BIGINT,
    pass_rate   DOUBLE
);

CREATE TABLE IF NOT EXISTS audit.layer_counts (
    run_id        VARCHAR,
    invoice_month VARCHAR,
    layer         VARCHAR,        -- raw | quarantine | validated | staging | duplicates_removed | fact
    row_count     BIGINT,
    recorded_at   TIMESTAMP
);
