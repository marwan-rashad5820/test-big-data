-- scripts/snowflake/final_tables.sql
-- Final dimension and fact tables
-- These persist and are updated via MERGE statements
-- NOTE: Snowflake standard tables do not enforce FOREIGN KEY constraints;
--       referential integrity is handled at the application/ETL layer.

USE DATABASE RETAIL_DB;
USE SCHEMA RETAIL_DW;

-- Customer dimension
CREATE TABLE IF NOT EXISTS DIM_CUSTOMERS (
    customer_sk   NUMBER(18,0),
    customer_id   VARCHAR(50),
    customer_name VARCHAR(100),
    segment       VARCHAR(50),
    created_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    updated_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Product dimension
CREATE TABLE IF NOT EXISTS DIM_PRODUCTS (
    product_sk    NUMBER(18,0),
    product_id    VARCHAR(50),
    product_name  VARCHAR(255),
    category      VARCHAR(100),
    sub_category  VARCHAR(100),
    created_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    updated_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Time dimension
CREATE TABLE IF NOT EXISTS DIM_TIME (
    date_sk        NUMBER(18,0),
    full_date      DATE,
    day            NUMBER(2,0),
    month          NUMBER(2,0),
    quarter        NUMBER(1,0),
    year           NUMBER(4,0),
    day_of_week    NUMBER(2,0),
    week_of_year   NUMBER(2,0),
    month_name     VARCHAR(20),
    day_name       VARCHAR(20),
    is_weekend     BOOLEAN,
    is_month_start BOOLEAN,
    is_year_start  BOOLEAN,
    created_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Payment dimension
CREATE TABLE IF NOT EXISTS DIM_PAYMENTS (
    payment_sk     NUMBER(18,0),
    payment_method VARCHAR(50),
    created_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Geolocation dimension
CREATE TABLE IF NOT EXISTS DIM_GEOLOCATION (
    geo_sk      NUMBER(18,0),
    postal_code VARCHAR(20),
    city        VARCHAR(100),
    state       VARCHAR(100),
    country     VARCHAR(100),
    region      VARCHAR(50),
    created_at  TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Fact table (clustered by time for query performance)
CREATE TABLE IF NOT EXISTS FACT_SALES (
    sale_id           NUMBER(18,0),
    customer_sk       NUMBER(18,0),
    product_sk        NUMBER(18,0),
    store_sk          NUMBER(18,0),
    time_sk           NUMBER(18,0),
    payment_sk        NUMBER(18,0),
    geo_sk            NUMBER(18,0),
    quantity_sold     INTEGER,
    unit_price        FLOAT,
    discount_amount   FLOAT,
    total_sale_amount FLOAT,
    profit            FLOAT,
    shipping_cost     FLOAT,
    sale_timestamp    TIMESTAMP_NTZ,
    created_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    updated_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY (time_sk, customer_sk);
