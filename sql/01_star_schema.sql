-- Analytical storage: staging + dimensional model (star schema) in DuckDB
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS mart;

CREATE TABLE IF NOT EXISTS staging.stg_sales (
    invoice_no VARCHAR, stock_code VARCHAR, description VARCHAR, quantity INTEGER,
    invoice_ts TIMESTAMP, invoice_date DATE, invoice_hour SMALLINT, invoice_month VARCHAR,
    unit_price DOUBLE, amount_gbp DOUBLE, fx_gbp_usd DOUBLE, fx_gbp_eur DOUBLE,
    amount_usd DOUBLE, amount_eur DOUBLE, customer_id BIGINT, country VARCHAR,
    is_cancellation BOOLEAN, is_non_product BOOLEAN, is_outlier BOOLEAN, has_customer BOOLEAN,
    _dq_warnings VARCHAR, _batch_id VARCHAR, _source_file VARCHAR, _source_row BIGINT
);

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key     INTEGER PRIMARY KEY,   -- yyyymmdd
    full_date    DATE NOT NULL,
    year         SMALLINT, quarter SMALLINT, month SMALLINT, month_name VARCHAR,
    year_month   VARCHAR, day SMALLINT, day_of_week SMALLINT, day_name VARCHAR,
    week_of_year SMALLINT, is_weekend BOOLEAN
);

CREATE TABLE IF NOT EXISTS dw.dim_country (
    country_key  INTEGER PRIMARY KEY,
    country_name VARCHAR UNIQUE NOT NULL,
    region       VARCHAR,
    is_domestic  BOOLEAN
);

CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_key     INTEGER PRIMARY KEY,
    stock_code      VARCHAR UNIQUE NOT NULL,
    description     VARCHAR,
    product_type    VARCHAR,            -- merchandise | service
    first_sold_date DATE,
    last_sold_date  DATE
);

CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_key        INTEGER PRIMARY KEY,   -- 0 = guest / unknown customer
    customer_id         BIGINT UNIQUE,
    home_country        VARCHAR,
    first_purchase_date DATE,
    last_purchase_date  DATE,
    is_guest            BOOLEAN
);

CREATE TABLE IF NOT EXISTS dw.fact_sales (
    sales_line_id   VARCHAR PRIMARY KEY,       -- source file + row number (lineage key)
    invoice_no      VARCHAR NOT NULL,
    date_key        INTEGER NOT NULL,
    customer_key    INTEGER NOT NULL,
    product_key     INTEGER NOT NULL,
    country_key     INTEGER NOT NULL,
    invoice_ts      TIMESTAMP,
    invoice_hour    SMALLINT,
    quantity        INTEGER,
    unit_price_gbp  DOUBLE,
    amount_gbp      DOUBLE,
    amount_usd      DOUBLE,
    amount_eur      DOUBLE,
    fx_gbp_usd      DOUBLE,
    fx_gbp_eur      DOUBLE,
    is_cancellation BOOLEAN,
    is_non_product  BOOLEAN,
    is_outlier      BOOLEAN,
    invoice_month   VARCHAR,
    _batch_id       VARCHAR,
    _loaded_at      TIMESTAMP
);
