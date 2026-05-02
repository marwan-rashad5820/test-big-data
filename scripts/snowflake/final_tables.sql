-- scripts/snowflake/final_tables.sql
-- Final dimension and fact tables
-- These persist and are updated via MERGE statements

USE DATABASE RETAIL_DB;
USE SCHEMA RETAIL_DW;

-- Customer dimension
CREATE TABLE IF NOT EXISTS DIM_CUSTOMERS (
    customer_sk   NUMBER(18,0) PRIMARY KEY,
    customer_id   VARCHAR(50) UNIQUE NOT NULL,
    customer_name VARCHAR(100),
    segment       VARCHAR(50),
    created_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    updated_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Product dimension
CREATE TABLE IF NOT EXISTS DIM_PRODUCTS (
    product_sk    NUMBER(18,0) PRIMARY KEY,
    product_id    VARCHAR(50) UNIQUE NOT NULL,
    product_name  VARCHAR(255),
    category      VARCHAR(100),
    sub_category  VARCHAR(100),
    created_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    updated_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Time dimension
CREATE TABLE IF NOT EXISTS DIM_TIME (
    date_sk        NUMBER(18,0) PRIMARY KEY,
    full_date      DATE UNIQUE NOT NULL,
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
    payment_sk    NUMBER(18,0) PRIMARY KEY,
    payment_method VARCHAR(50) NOT NULL,
    created_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Geolocation dimension
CREATE TABLE IF NOT EXISTS DIM_GEOLOCATION (
    geo_sk      NUMBER(18,0) PRIMARY KEY,
    postal_code VARCHAR(20) UNIQUE NOT NULL,
    city        VARCHAR(100),
    state       VARCHAR(100),
    country     VARCHAR(100),
    region      VARCHAR(50),
    created_at  TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Fact table
CREATE TABLE IF NOT EXISTS FACT_SALES (
    sale_id           NUMBER(18,0) PRIMARY KEY,
    customer_sk       NUMBER(18,0) NOT NULL,
    product_sk        NUMBER(18,0) NOT NULL,
    store_sk          NUMBER(18,0) NOT NULL,
    time_sk           NUMBER(18,0) NOT NULL,
    payment_sk        NUMBER(18,0) NOT NULL,
    geo_sk            NUMBER(18,0) NOT NULL,
    quantity_sold     INTEGER,
    unit_price        FLOAT,
    discount_amount   FLOAT,
    total_sale_amount FLOAT,
    profit            FLOAT,
    shipping_cost     FLOAT,
    sale_timestamp    TIMESTAMP_NTZ,
    created_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    updated_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT fk_customer FOREIGN KEY (customer_sk) REFERENCES DIM_CUSTOMERS(customer_sk),
    CONSTRAINT fk_product FOREIGN KEY (product_sk) REFERENCES DIM_PRODUCTS(product_sk),
    CONSTRAINT fk_time FOREIGN KEY (time_sk) REFERENCES DIM_TIME(date_sk),
    CONSTRAINT fk_payment FOREIGN KEY (payment_sk) REFERENCES DIM_PAYMENTS(payment_sk),
    CONSTRAINT fk_geo FOREIGN KEY (geo_sk) REFERENCES DIM_GEOLOCATION(geo_sk)
);

-- Create indexes for performance
CREATE INDEX IF NOT EXISTS idx_fact_customer ON FACT_SALES(customer_sk);
CREATE INDEX IF NOT EXISTS idx_fact_product ON FACT_SALES(product_sk);
CREATE INDEX IF NOT EXISTS idx_fact_time ON FACT_SALES(time_sk);
