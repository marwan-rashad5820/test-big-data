-- scripts/snowflake/merge_fact.sql
-- MERGE fact table (upsert based on sale_id)

USE DATABASE RETAIL_DB;
USE SCHEMA RETAIL_DW;

MERGE INTO FACT_SALES tgt
USING STG_FACT_SALES src
ON tgt.sale_id = src.sale_id
WHEN MATCHED THEN UPDATE SET
    tgt.quantity_sold = src.quantity_sold,
    tgt.unit_price = src.unit_price,
    tgt.discount_amount = src.discount_amount,
    tgt.total_sale_amount = src.total_sale_amount,
    tgt.profit = src.profit,
    tgt.updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    sale_id, customer_sk, product_sk, store_sk, time_sk,
    payment_sk, geo_sk, quantity_sold, unit_price,
    discount_amount, total_sale_amount, profit, sale_timestamp
) VALUES (
    src.sale_id, src.customer_sk, src.product_sk, src.store_sk,
    src.time_sk, src.payment_sk, src.geo_sk, src.quantity_sold,
    src.unit_price, src.discount_amount, src.total_sale_amount,
    src.profit, src.sale_timestamp
);
