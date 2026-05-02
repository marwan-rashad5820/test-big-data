-- scripts/snowflake/merge_customers.sql
-- MERGE customer dimension (SCD Type 1)

USE DATABASE RETAIL_DB;
USE SCHEMA RETAIL_DW;

MERGE INTO DIM_CUSTOMERS tgt
USING STG_DIM_CUSTOMERS src
ON tgt.customer_sk = src.customer_sk
WHEN MATCHED THEN UPDATE SET
    tgt.customer_id = src.customer_id,
    tgt.customer_name = src.customer_name,
    tgt.segment = src.segment,
    tgt.updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    customer_sk, customer_id, customer_name, segment, updated_at
) VALUES (
    src.customer_sk, src.customer_id, src.customer_name,
    src.segment, CURRENT_TIMESTAMP()
);
