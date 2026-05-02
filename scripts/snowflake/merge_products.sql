-- scripts/snowflake/merge_products.sql
-- MERGE product dimension (SCD Type 1)

USE DATABASE RETAIL_DB;
USE SCHEMA RETAIL_DW;

MERGE INTO DIM_PRODUCTS tgt
USING STG_DIM_PRODUCTS src
ON tgt.product_sk = src.product_sk
WHEN MATCHED THEN UPDATE SET
    tgt.product_id = src.product_id,
    tgt.product_name = src.product_name,
    tgt.category = src.category,
    tgt.sub_category = src.sub_category,
    tgt.updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    product_sk, product_id, product_name, category, sub_category, updated_at
) VALUES (
    src.product_sk, src.product_id, src.product_name,
    src.category, src.sub_category, CURRENT_TIMESTAMP()
);
