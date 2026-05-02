-- scripts/snowflake/dq_checks.sql
-- Data Quality Checks

USE DATABASE RETAIL_DB;
USE SCHEMA RETAIL_DW;

-- Check 1: Row count validation
SELECT 
    'row_count_check' as check_name,
    CASE 
        WHEN COUNT(*) < 1000 THEN 'FAIL'
        ELSE 'PASS'
    END as status,
    COUNT(*) as row_count
FROM FACT_SALES;

-- Check 2: Null FK check
SELECT 
    'null_fk_check' as check_name,
    CASE 
        WHEN COUNT(*) > 0 THEN 'FAIL'
        ELSE 'PASS'
    END as status,
    COUNT(*) as null_count
FROM FACT_SALES
WHERE customer_sk IS NULL 
   OR product_sk IS NULL 
   OR time_sk IS NULL;

-- Check 3: Duplicate check
SELECT 
    'duplicate_check' as check_name,
    CASE 
        WHEN COUNT(*) > 0 THEN 'FAIL'
        ELSE 'PASS'
    END as status,
    COUNT(*) as duplicate_count
FROM (
    SELECT sale_id, COUNT(*) 
    FROM FACT_SALES 
    GROUP BY sale_id 
    HAVING COUNT(*) > 1
);

-- Check 4: Negative values check
SELECT 
    'negative_values_check' as check_name,
    CASE 
        WHEN COUNT(*) > 0 THEN 'FAIL'
        ELSE 'PASS'
    END as status,
    COUNT(*) as invalid_count
FROM FACT_SALES
WHERE quantity_sold < 0 
   OR unit_price < 0 
   OR total_sale_amount < 0;

-- Check 5: Dimension referential integrity
SELECT 
    'referential_integrity_check' as check_name,
    CASE 
        WHEN COUNT(*) > 0 THEN 'FAIL'
        ELSE 'PASS'
    END as status,
    COUNT(*) as orphan_count
FROM FACT_SALES f
LEFT JOIN DIM_CUSTOMERS c ON f.customer_sk = c.customer_sk
WHERE c.customer_sk IS NULL;
