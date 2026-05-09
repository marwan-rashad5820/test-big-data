# Retail Sales Batch Pipeline — Implementation Plan

**Stack:** HDFS · PySpark · YARN · Apache Airflow · Snowflake  
**Goal:** Raw CSV → Star Schema Data Warehouse

---

## Table of Contents

1. [Architecture Overview](#1-architecture-overview)
2. [Environment Setup](#2-environment-setup)
3. [Data Ingestion Layer](#3-data-ingestion-layer)
4. [Spark Transformation Layer](#4-spark-transformation-layer)
5. [Snowflake Loading Strategy](#5-snowflake-loading-strategy)
6. [Airflow Orchestration](#6-airflow-orchestration)
7. [Data Quality Checks](#7-data-quality-checks)
8. [Project File & Folder Structure](#8-project-file--folder-structure)
9. [Execution Flow — Step by Step](#9-execution-flow--step-by-step)
10. [Common Pitfalls & How to Avoid Them](#10-common-pitfalls--how-to-avoid-them)

---

## 1. Architecture Overview

### Data Flow Diagram

```
┌─────────────────────────────────────────────────────────────────────────┐
│  LAYER 1 — INGESTION                                                    │
│                                                                         │
│   [Kaggle CSV] ──── hdfs dfs -put ────▶ [HDFS /retail/raw/]            │
└─────────────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  LAYER 2 — STORAGE (HDFS)                                               │
│                                                                         │
│   /retail/raw/         ← original CSV, never modified                   │
│   /retail/staging/     ← intermediate Parquet after cleaning            │
│   /retail/processed/   ← final cleaned Parquet per dimension/fact       │
└─────────────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  LAYER 3 — PROCESSING (Spark on YARN)                                   │
│                                                                         │
│   PySpark reads HDFS ──▶ clean ──▶ build dims ──▶ build fact            │
│                    YARN manages executor memory/CPU                     │
└─────────────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  LAYER 4 — LOADING (spark-snowflake connector)                          │
│                                                                         │
│   Spark DataFrames ──▶ Snowflake STG_* tables ──▶ MERGE INTO finals    │
└─────────────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  LAYER 5 — SERVING (Snowflake Star Schema)                              │
│                                                                         │
│   fact_sales ◀──▶ dim_customers / dim_products / dim_stores /           │
│                   dim_time / dim_payments / dim_geolocation             │
│                                                                         │
│   Consumed by: BI tools, SQL queries, dashboards                        │
└─────────────────────────────────────────────────────────────────────────┘

                ┌─────────────────────────────────┐
                │  AIRFLOW DAG (orchestrates all)  │
                │  triggers every task in order    │
                │  retries on failure              │
                └─────────────────────────────────┘
```

### How Each Tool Connects to the Next

- **CSV → HDFS:** `hdfs dfs -put` copies the local file into HDFS raw zone.
- **HDFS → Spark:** Spark reads HDFS natively via `hdfs://localhost:9000/...` URIs.
- **Spark → YARN:** Spark submits executors to YARN as the cluster manager; YARN schedules containers on the NodeManager.
- **Spark → Snowflake:** The `spark-snowflake` connector uses Snowflake's internal stage to bulk-load DataFrames without intermediate files.
- **Airflow → Spark:** `SparkSubmitOperator` calls `spark-submit` with the correct job script.
- **Airflow → Snowflake:** `SnowflakeOperator` runs SQL (MERGE statements, DQ checks) directly against Snowflake.

---

## 2. Environment Setup

### What to Install

```bash
# Java 8 or 11 (required by Hadoop and Spark)
sudo apt-get install openjdk-11-jdk

# Hadoop 3.3.x (HDFS + YARN)
wget https://downloads.apache.org/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
tar -xzf hadoop-3.3.6.tar.gz -C /opt/
export HADOOP_HOME=/opt/hadoop-3.3.6
export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin

# Spark 3.4.x (pre-built for Hadoop 3)
wget https://downloads.apache.org/spark/spark-3.4.2/spark-3.4.2-bin-hadoop3.tgz
tar -xzf spark-3.4.2-bin-hadoop3.tgz -C /opt/
export SPARK_HOME=/opt/spark-3.4.2-bin-hadoop3
export PATH=$PATH:$SPARK_HOME/bin

# Airflow 2.8.x + providers
pip install "apache-airflow==2.8.1" \
  "apache-airflow-providers-apache-spark==4.1.5" \
  "apache-airflow-providers-snowflake==5.1.1"

# Snowflake Spark connector JARs → place in $SPARK_HOME/jars/
# net.snowflake:spark-snowflake_2.12:2.12.0-spark_3.4
# net.snowflake:snowflake-jdbc:3.14.4
# Download from Maven Central and copy manually
```

### Key Config Files

**`$HADOOP_HOME/etc/hadoop/core-site.xml`**

```xml
<configuration>
  <property>
    <name>fs.defaultFS</name>
    <value>hdfs://localhost:9000</value>
  </property>
</configuration>
```

**`$HADOOP_HOME/etc/hadoop/hdfs-site.xml`**

```xml
<configuration>
  <property>
    <name>dfs.replication</name>
    <value>1</value>
  </property>
  <property>
    <name>dfs.namenode.name.dir</name>
    <value>/opt/hadoop-data/namenode</value>
  </property>
  <property>
    <name>dfs.datanode.data.dir</name>
    <value>/opt/hadoop-data/datanode</value>
  </property>
</configuration>
```

**`$HADOOP_HOME/etc/hadoop/yarn-site.xml`**

```xml
<configuration>
  <property>
    <name>yarn.nodemanager.aux-services</name>
    <value>mapreduce_shuffle</value>
  </property>
  <property>
    <name>yarn.nodemanager.resource.memory-mb</name>
    <value>8192</value>
  </property>
  <property>
    <name>yarn.nodemanager.resource.cpu-vcores</name>
    <value>4</value>
  </property>
  <property>
    <name>yarn.scheduler.maximum-allocation-mb</name>
    <value>8192</value>
  </property>
  <!-- Disable virtual memory check on laptops -->
  <property>
    <name>yarn.nodemanager.vmem-check-enabled</name>
    <value>false</value>
  </property>
</configuration>
```

**`$SPARK_HOME/conf/spark-defaults.conf`**

```
spark.master                     yarn
spark.submit.deployMode          client
spark.driver.memory              2g
spark.executor.memory            2g
spark.executor.cores             2
spark.sql.shuffle.partitions     8
spark.hadoop.fs.defaultFS        hdfs://localhost:9000
```

**`~/airflow/airflow.cfg`** (key lines to change)

```
executor = LocalExecutor
sql_alchemy_conn = sqlite:////home/<user>/airflow/airflow.db
load_examples = False
```

### Python Packages (`requirements.txt`)

```
apache-airflow==2.8.1
apache-airflow-providers-apache-spark==4.1.5
apache-airflow-providers-snowflake==5.1.1
pyspark==3.4.2
snowflake-connector-python==3.6.0
pandas==2.1.4
great-expectations==0.18.12
```

### Snowflake Connection in Airflow UI

Go to **Admin → Connections → Add Connection** and fill in:

| Field | Value |
|---|---|
| Conn ID | `snowflake_default` |
| Conn Type | `Snowflake` |
| Account | `<your_account>.snowflakecomputing.com` |
| Login | your username |
| Password | your password |
| Schema | `RETAIL_DW` |
| Database | `RETAIL_DB` |
| Warehouse | `COMPUTE_WH` |
| Role | `SYSADMIN` |

---

## 3. Data Ingestion Layer

### Push Raw CSV to HDFS

```bash
# Format namenode — first time ONLY
hdfs namenode -format

# Start HDFS and YARN
$HADOOP_HOME/sbin/start-dfs.sh
$HADOOP_HOME/sbin/start-yarn.sh

# Create directory structure
hdfs dfs -mkdir -p /retail/raw
hdfs dfs -mkdir -p /retail/staging
hdfs dfs -mkdir -p /retail/processed

# Push the raw CSV
hdfs dfs -put /home/<user>/data/superstore_sales.csv /retail/raw/

# Verify
hdfs dfs -ls /retail/raw/
```

### Recommended HDFS Directory Structure

```
/retail/
  raw/
    superstore_sales.csv          ← original, never overwritten
  staging/
    dim_customers/
    dim_products/
    dim_stores/
    dim_time/
    dim_payments/
    dim_geolocation/
    fact_sales/
  processed/
    dim_customers/                ← final cleaned Parquet
    dim_products/
    dim_stores/
    dim_time/
    dim_payments/
    dim_geolocation/
    fact_sales/
```

### Schema Inference vs Manual Schema

Never use `inferSchema=true` in production. Spark reads the entire file twice to infer types and commonly misclassifies mixed columns as strings (e.g., `discount=0.15` becomes `"0.15"`). Always define the schema explicitly:

```python
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

raw_schema = StructType([
    StructField("row_id",        IntegerType(),  True),
    StructField("order_id",      StringType(),   True),
    StructField("order_date",    StringType(),   True),  # cast to DateType later
    StructField("ship_date",     StringType(),   True),
    StructField("ship_mode",     StringType(),   True),
    StructField("customer_id",   StringType(),   True),
    StructField("customer_name", StringType(),   True),
    StructField("segment",       StringType(),   True),
    StructField("country",       StringType(),   True),
    StructField("city",          StringType(),   True),
    StructField("state",         StringType(),   True),
    StructField("postal_code",   StringType(),   True),
    StructField("region",        StringType(),   True),
    StructField("product_id",    StringType(),   True),
    StructField("category",      StringType(),   True),
    StructField("sub_category",  StringType(),   True),
    StructField("product_name",  StringType(),   True),
    StructField("sales",         DoubleType(),   True),
    StructField("quantity",      IntegerType(),  True),
    StructField("discount",      DoubleType(),   True),
    StructField("profit",        DoubleType(),   True),
])
```

---

## 4. Spark Transformation Layer

All transformation logic lives in `spark_jobs/`. Each job is submitted independently by Airflow.

### 4a. Read Raw CSV from HDFS

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("RetailSalesETL") \
    .config("spark.master", "yarn") \
    .config(
        "spark.jars",
        "/opt/spark/jars/spark-snowflake_2.12-2.12.0-spark_3.4.jar,"
        "/opt/spark/jars/snowflake-jdbc-3.14.4.jar"
    ) \
    .getOrCreate()

HDFS_RAW = "hdfs://localhost:9000/retail/raw/superstore_sales.csv"

df_raw = spark.read \
    .option("header", "true") \
    .option("inferSchema", "false") \
    .schema(raw_schema) \
    .csv(HDFS_RAW)

print(f"Row count: {df_raw.count()}")
df_raw.printSchema()
```

### 4b. Data Cleaning

```python
from pyspark.sql import functions as F
from pyspark.sql.functions import col, trim, upper, to_date, when, concat_ws

def clean_dataframe(df):
    # Drop fully empty rows
    df = df.dropna(how="all")

    # Drop duplicates on natural key
    df = df.dropDuplicates(["order_id", "product_id", "customer_id"])

    # Trim whitespace from all string columns
    string_cols = [f.name for f in df.schema.fields if str(f.dataType) == "StringType()"]
    for c in string_cols:
        df = df.withColumn(c, trim(col(c)))

    # Standardize categorical columns to uppercase
    for c in ["segment", "category", "sub_category", "region", "ship_mode", "country", "state"]:
        df = df.withColumn(c, upper(col(c)))

    # Cast date strings to DateType
    df = df.withColumn("order_date", to_date(col("order_date"), "MM/dd/yyyy"))
    df = df.withColumn("ship_date",  to_date(col("ship_date"),  "MM/dd/yyyy"))

    # Fill nulls in numeric columns with business defaults
    df = df.withColumn("discount", when(col("discount").isNull(), 0.0).otherwise(col("discount")))
    df = df.withColumn("profit",   when(col("profit").isNull(),   0.0).otherwise(col("profit")))
    df = df.withColumn("quantity", when(col("quantity").isNull(), 1).otherwise(col("quantity")))

    # Derived column: total_sale_amount
    df = df.withColumn(
        "total_sale_amount",
        col("sales") * col("quantity") * (1 - col("discount"))
    )

    # Derived column: shipping_cost (not in Superstore dataset; placeholder)
    df = df.withColumn("shipping_cost", F.lit(0.0))

    # Remove obviously bad rows
    df = df.filter(col("sales") > 0)
    df = df.filter(col("order_date").isNotNull())

    return df

df_clean = clean_dataframe(df_raw)
```

### 4c. Surrogate Key Generation

Use a hash-based surrogate key — it is deterministic across runs, meaning the same natural key always produces the same SK. This makes the pipeline idempotent.

```python
def add_surrogate_key(df, sk_col_name, natural_key_col):
    """
    Creates a stable integer surrogate key from a natural key column.
    F.hash() is deterministic for the same input across runs.
    """
    df = df.withColumn(
        sk_col_name,
        F.abs(F.hash(col(natural_key_col))).cast("long")
    )
    return df
```

> **Why not `monotonically_increasing_id()`?** Because its output depends on the number of partitions at runtime. The same row gets a different SK every time Spark re-partitions the data, which breaks dimension joins in the fact table.

### 4d. Slowly Changing Dimension (SCD Type 1) Strategy

For this batch pipeline, SCD Type 1 (overwrite) is the correct choice. When a dimension attribute changes (e.g., a customer moves to a different segment), the old value is simply overwritten with the new value — no history is kept.

In Spark, this is simple: every run rebuilds the entire dimension DataFrame from the latest cleaned data. The history-less update is then applied in Snowflake via `MERGE INTO` (see Section 5). Spark itself has no memory of previous runs.

### 4e. Build Dimension DataFrames

```python
from pyspark.sql.functions import (
    col, year, month, dayofmonth, dayofweek,
    quarter, weekofyear, date_format, concat_ws
)
from pyspark.sql import Row

# ── dim_customers ────────────────────────────────────────────────────────
dim_customers = df_clean \
    .select("customer_id", "customer_name", "segment") \
    .dropDuplicates(["customer_id"])

dim_customers = add_surrogate_key(dim_customers, "customer_sk", "customer_id")

dim_customers = dim_customers.select(
    "customer_sk", "customer_id", "customer_name", "segment"
)


# ── dim_products ─────────────────────────────────────────────────────────
dim_products = df_clean \
    .select("product_id", "product_name", "category", "sub_category") \
    .dropDuplicates(["product_id"])

dim_products = add_surrogate_key(dim_products, "product_sk", "product_id")

dim_products = dim_products.select(
    "product_sk", "product_id", "product_name", "category", "sub_category"
)


# ── dim_stores ───────────────────────────────────────────────────────────
# Superstore has no explicit store — derive from region + city + state
dim_stores = df_clean \
    .select("region", "city", "state") \
    .dropDuplicates(["region", "city", "state"])

dim_stores = dim_stores.withColumn(
    "store_natural_key",
    concat_ws("_", col("region"), col("city"), col("state"))
)
dim_stores = add_surrogate_key(dim_stores, "store_sk", "store_natural_key")

dim_stores = dim_stores.select(
    col("store_sk"),
    col("store_natural_key").alias("store_id"),
    col("region"), col("city"), col("state")
)


# ── dim_time ─────────────────────────────────────────────────────────────
dim_time = df_clean.select("order_date").dropDuplicates(["order_date"])

dim_time = dim_time \
    .withColumn("date_sk",     F.abs(F.hash(col("order_date").cast("string"))).cast("long")) \
    .withColumn("full_date",   col("order_date")) \
    .withColumn("day",         dayofmonth(col("order_date"))) \
    .withColumn("month",       month(col("order_date"))) \
    .withColumn("quarter",     quarter(col("order_date"))) \
    .withColumn("year",        year(col("order_date"))) \
    .withColumn("day_of_week", dayofweek(col("order_date"))) \
    .withColumn("week_of_year",weekofyear(col("order_date"))) \
    .withColumn("month_name",  date_format(col("order_date"), "MMMM")) \
    .withColumn("is_weekend",  (dayofweek(col("order_date")).isin([1, 7])).cast("boolean"))

dim_time = dim_time.select(
    "date_sk", "full_date", "day", "month", "quarter", "year",
    "day_of_week", "week_of_year", "month_name", "is_weekend"
)


# ── dim_payments ─────────────────────────────────────────────────────────
# Superstore has no payment data — create a static placeholder dimension
payment_rows = [
    Row(payment_sk=1, payment_method="CREDIT_CARD"),
    Row(payment_sk=2, payment_method="DEBIT_CARD"),
    Row(payment_sk=3, payment_method="CASH"),
    Row(payment_sk=4, payment_method="UNKNOWN"),
]
dim_payments = spark.createDataFrame(payment_rows)


# ── dim_geolocation ──────────────────────────────────────────────────────
dim_geolocation = df_clean \
    .select("postal_code", "city", "state", "country", "region") \
    .dropDuplicates(["postal_code"])

dim_geolocation = add_surrogate_key(dim_geolocation, "geo_sk", "postal_code")

dim_geolocation = dim_geolocation.select(
    "geo_sk", "postal_code", "city", "state", "country", "region"
)
```

### 4f. Build fact_sales DataFrame

```python
# Prepare the store natural key on the clean DataFrame
df_fact_prep = df_clean.withColumn(
    "store_natural_key",
    concat_ws("_", col("region"), col("city"), col("state"))
)

# Join each dimension to get its surrogate key
df_fact = df_fact_prep.join(
    dim_customers.select("customer_id", "customer_sk"),
    on="customer_id", how="left"
)

df_fact = df_fact.join(
    dim_products.select("product_id", "product_sk"),
    on="product_id", how="left"
)

df_fact = df_fact.join(
    dim_stores.select(col("store_id"), col("store_sk")),
    df_fact["store_natural_key"] == dim_stores["store_id"],
    how="left"
)

df_fact = df_fact.join(
    dim_time.select(col("full_date"), col("date_sk").alias("time_sk")),
    df_fact["order_date"] == dim_time["full_date"],
    how="left"
)

df_fact = df_fact.join(
    dim_geolocation.select("postal_code", "geo_sk"),
    on="postal_code", how="left"
)

# Use payment_sk=4 (UNKNOWN) — Superstore has no payment data
df_fact = df_fact.withColumn("payment_sk", F.lit(4).cast("long"))

# Generate fact surrogate key
df_fact = df_fact.withColumn(
    "sale_id",
    F.abs(F.hash(concat_ws("_", col("order_id"), col("product_id")))).cast("long")
)

# Final column selection — exactly matching the star schema
fact_sales = df_fact.select(
    col("sale_id"),
    col("customer_sk"),
    col("product_sk"),
    col("store_sk"),
    col("time_sk"),
    col("payment_sk"),
    col("geo_sk"),
    col("quantity").alias("quantity_sold"),
    col("sales").alias("unit_price"),
    col("discount").alias("discount_amount"),
    col("total_sale_amount"),
    col("profit"),
    col("shipping_cost"),
    col("order_date").cast("timestamp").alias("sale_timestamp")
)

# Fail loudly if any surrogate key join produced nulls
null_sk_count = fact_sales.filter(
    col("customer_sk").isNull() |
    col("product_sk").isNull() |
    col("store_sk").isNull() |
    col("time_sk").isNull()
).count()

if null_sk_count > 0:
    raise ValueError(
        f"FACT TABLE: {null_sk_count} rows have null surrogate keys — check dimension joins."
    )
```

### 4g. Write DataFrames to Snowflake Staging Tables

```python
SNOWFLAKE_OPTIONS = {
    "sfURL":       "<account>.snowflakecomputing.com",
    "sfUser":      "<username>",
    "sfPassword":  "<password>",
    "sfDatabase":  "RETAIL_DB",
    "sfSchema":    "RETAIL_DW",
    "sfWarehouse": "COMPUTE_WH",
    "sfRole":      "SYSADMIN",
}

def write_to_snowflake(df, table_name):
    df.write \
      .format("net.snowflake.spark.snowflake") \
      .options(**SNOWFLAKE_OPTIONS) \
      .option("dbtable", f"STG_{table_name.upper()}") \
      .mode("overwrite") \
      .save()
    print(f"Written {df.count()} rows to STG_{table_name.upper()}")

write_to_snowflake(dim_customers,   "dim_customers")
write_to_snowflake(dim_products,    "dim_products")
write_to_snowflake(dim_stores,      "dim_stores")
write_to_snowflake(dim_time,        "dim_time")
write_to_snowflake(dim_payments,    "dim_payments")
write_to_snowflake(dim_geolocation, "dim_geolocation")
write_to_snowflake(fact_sales,      "fact_sales")
```

---

## 5. Snowflake Loading Strategy

### Initial Setup SQL

```sql
-- Run once to create the environment
CREATE DATABASE IF NOT EXISTS RETAIL_DB;
CREATE SCHEMA  IF NOT EXISTS RETAIL_DB.RETAIL_DW;

CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH
  WAREHOUSE_SIZE = 'X-SMALL'
  AUTO_SUSPEND   = 120
  AUTO_RESUME    = TRUE;

USE ROLE SYSADMIN;
USE DATABASE RETAIL_DB;
USE SCHEMA RETAIL_DW;
```

### Staging Tables

Spark writes to staging tables first. If the Spark job crashes mid-write, the staging table is incomplete but the final production table is untouched. The `MERGE` only runs after a confirmed successful Spark write.

```sql
CREATE OR REPLACE TABLE STG_DIM_CUSTOMERS (
    customer_sk   NUMBER,
    customer_id   VARCHAR(50),
    customer_name VARCHAR(100),
    segment       VARCHAR(50)
);

CREATE OR REPLACE TABLE STG_DIM_PRODUCTS (
    product_sk   NUMBER,
    product_id   VARCHAR(50),
    product_name VARCHAR(255),
    category     VARCHAR(100),
    sub_category VARCHAR(100)
);

-- Create all other STG_DIM_* tables similarly ...

CREATE OR REPLACE TABLE STG_FACT_SALES (
    sale_id           NUMBER,
    customer_sk       NUMBER,
    product_sk        NUMBER,
    store_sk          NUMBER,
    time_sk           NUMBER,
    payment_sk        NUMBER,
    geo_sk            NUMBER,
    quantity_sold     INTEGER,
    unit_price        FLOAT,
    discount_amount   FLOAT,
    total_sale_amount FLOAT,
    profit            FLOAT,
    shipping_cost     FLOAT,
    sale_timestamp    TIMESTAMP_NTZ
);
```

### Final Tables and MERGE INTO (Upsert / SCD Type 1)

```sql
-- Create the final dimension table
CREATE TABLE IF NOT EXISTS DIM_CUSTOMERS (
    customer_sk   NUMBER        PRIMARY KEY,
    customer_id   VARCHAR(50)   UNIQUE,
    customer_name VARCHAR(100),
    segment       VARCHAR(50),
    updated_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- MERGE: overwrite changed attributes (SCD Type 1)
MERGE INTO DIM_CUSTOMERS tgt
USING STG_DIM_CUSTOMERS src
ON tgt.customer_sk = src.customer_sk
WHEN MATCHED THEN UPDATE SET
    tgt.customer_id   = src.customer_id,
    tgt.customer_name = src.customer_name,
    tgt.segment       = src.segment,
    tgt.updated_at    = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    customer_sk, customer_id, customer_name, segment, updated_at
) VALUES (
    src.customer_sk, src.customer_id, src.customer_name,
    src.segment, CURRENT_TIMESTAMP()
);
```

For `FACT_SALES`, facts are immutable — only insert new rows, never update:

```sql
CREATE TABLE IF NOT EXISTS FACT_SALES (
    sale_id           NUMBER        PRIMARY KEY,
    customer_sk       NUMBER,
    product_sk        NUMBER,
    store_sk          NUMBER,
    time_sk           NUMBER,
    payment_sk        NUMBER,
    geo_sk            NUMBER,
    quantity_sold     INTEGER,
    unit_price        FLOAT,
    discount_amount   FLOAT,
    total_sale_amount FLOAT,
    profit            FLOAT,
    shipping_cost     FLOAT,
    sale_timestamp    TIMESTAMP_NTZ
);

-- Insert only rows that don't already exist — prevents duplicates on re-runs
MERGE INTO FACT_SALES tgt
USING STG_FACT_SALES src
ON tgt.sale_id = src.sale_id
WHEN NOT MATCHED THEN INSERT VALUES (
    src.sale_id, src.customer_sk, src.product_sk, src.store_sk, src.time_sk,
    src.payment_sk, src.geo_sk, src.quantity_sold, src.unit_price,
    src.discount_amount, src.total_sale_amount, src.profit,
    src.shipping_cost, src.sale_timestamp
);
-- No WHEN MATCHED UPDATE: facts are immutable
```

---

## 6. Airflow Orchestration

### One DAG or Multiple?

Use a **single DAG**. The pipeline has one data source, strict linear dependencies, and a single target. Multiple DAGs would add cross-DAG dependency coordination complexity with no benefit at this scale.

### DAG Task Dependency Diagram

```
ingest_to_hdfs
      │
clean_data
      │
      ├── build_dim_customers
      ├── build_dim_products
      ├── build_dim_stores
      ├── build_dim_time
      ├── build_dim_payments
      └── build_dim_geolocation
              │  (all 6 must complete before continuing)
      build_fact_sales
              │
      load_staging_to_snowflake  (MERGE all dims + fact)
              │
      dq_checks
              │
      notify_success
```

### DAG Code

```python
# dags/retail_pipeline_dag.py

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.operators.bash import BashOperator

SPARK_CONN_ID = "spark_default"
SF_CONN_ID    = "snowflake_default"
SPARK_JOBS    = "/opt/airflow/spark_jobs"

default_args = {
    "owner":            "student",
    "depends_on_past":  False,
    "start_date":       datetime(2024, 1, 1),
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="retail_sales_pipeline",
    default_args=default_args,
    schedule_interval="0 2 * * *",   # every day at 02:00
    catchup=False,                    # never backfill historical runs
    max_active_runs=1,                # prevent overlapping executions
    tags=["retail", "batch"],
) as dag:

    ingest = BashOperator(
        task_id="ingest_to_hdfs",
        bash_command=(
            "hdfs dfs -put -f /home/student/data/superstore_sales.csv "
            "/retail/raw/superstore_sales.csv"
        ),
    )

    clean = SparkSubmitOperator(
        task_id="clean_data",
        application=f"{SPARK_JOBS}/clean_job.py",
        conn_id=SPARK_CONN_ID,
        executor_memory="2g",
        driver_memory="1g",
    )

    dim_tasks = []
    for dim in ["customers", "products", "stores", "time", "payments", "geolocation"]:
        t = SparkSubmitOperator(
            task_id=f"build_dim_{dim}",
            application=f"{SPARK_JOBS}/dim_{dim}_job.py",
            conn_id=SPARK_CONN_ID,
            executor_memory="2g",
        )
        dim_tasks.append(t)

    build_fact = SparkSubmitOperator(
        task_id="build_fact_sales",
        application=f"{SPARK_JOBS}/fact_sales_job.py",
        conn_id=SPARK_CONN_ID,
        executor_memory="4g",   # fact job needs more memory
    )

    merge_sql = """
        CALL RETAIL_DW.MERGE_ALL_DIMS();
        CALL RETAIL_DW.MERGE_FACT_SALES();
    """
    load = SnowflakeOperator(
        task_id="load_staging_to_snowflake",
        sql=merge_sql,
        snowflake_conn_id=SF_CONN_ID,
    )

    dq = SnowflakeOperator(
        task_id="dq_checks",
        sql="sql/dq_checks.sql",
        snowflake_conn_id=SF_CONN_ID,
    )

    notify = BashOperator(
        task_id="notify_success",
        bash_command="echo 'Pipeline completed successfully: $(date)'",
    )

    # Wire up dependencies
    ingest >> clean >> dim_tasks >> build_fact >> load >> dq >> notify
```

### Schedule & Retry Notes

- `schedule_interval="0 2 * * *"` — runs at 2 AM daily, giving daytime for analysts to query fresh data.
- `catchup=False` — prevents Airflow from attempting to run every missed day between `start_date` and today when the DAG is first enabled (a very common student mistake).
- `retries=2` with `retry_delay=5m` — handles transient YARN timeouts or network blips gracefully without manual intervention.
- `max_active_runs=1` — ensures a slow run from yesterday doesn't overlap with today's run.

---

## 7. Data Quality Checks

### Where to Add Validation Checkpoints

| Checkpoint | What to check |
|---|---|
| After `clean_data` | Row count > 0, null rate on critical columns < 1% |
| After each dim build | No duplicate surrogate keys |
| After `build_fact_sales` | No null SKs, row count matches expectations |
| After `load_staging_to_snowflake` | Snowflake row counts match Spark output |
| After `dq_checks` task | All SQL checks return PASS |

### DQ Check SQL (`sql/dq_checks.sql`)

```sql
-- 1. Row count: fact table must not be empty
SELECT CASE
  WHEN COUNT(*) = 0 THEN 'FAIL: fact_sales is empty'
  ELSE 'PASS: row count ok'
END AS row_count_check
FROM FACT_SALES;

-- 2. Null surrogate keys
SELECT CASE
  WHEN COUNT(*) > 0 THEN 'FAIL: null surrogate keys in fact_sales'
  ELSE 'PASS: no null SKs'
END AS null_sk_check
FROM FACT_SALES
WHERE customer_sk IS NULL
   OR product_sk  IS NULL
   OR store_sk    IS NULL
   OR time_sk     IS NULL;

-- 3. Duplicate fact rows
SELECT CASE
  WHEN MAX(cnt) > 1 THEN 'FAIL: duplicate sale_ids in fact_sales'
  ELSE 'PASS: no duplicates'
END AS duplicate_check
FROM (
  SELECT sale_id, COUNT(*) AS cnt
  FROM FACT_SALES
  GROUP BY sale_id
) sub;

-- 4. Referential integrity: every customer_sk in fact must exist in dim
SELECT CASE
  WHEN COUNT(*) > 0 THEN 'FAIL: orphan customer_sk in fact_sales'
  ELSE 'PASS: referential integrity ok'
END AS ref_integrity_customers
FROM FACT_SALES f
LEFT JOIN DIM_CUSTOMERS d ON f.customer_sk = d.customer_sk
WHERE d.customer_sk IS NULL;

-- 5. Date range validation
SELECT CASE
  WHEN MIN(sale_timestamp) < '2015-01-01'
    OR MAX(sale_timestamp) > CURRENT_TIMESTAMP()
  THEN 'FAIL: sale_timestamp out of expected range'
  ELSE 'PASS: dates in range'
END AS date_range_check
FROM FACT_SALES;
```

### Failing the Pipeline Gracefully

Add a final aggregation query that counts total failures. If any check fails, raise a Python exception so Airflow marks the DAG run as failed and stops downstream tasks:

```python
# In a PythonOperator after dq_checks:
import snowflake.connector

def assert_dq_pass(**context):
    conn = snowflake.connector.connect(
        user="<user>", password="<pass>",
        account="<account>", database="RETAIL_DB",
        schema="RETAIL_DW", warehouse="COMPUTE_WH"
    )
    cur = conn.cursor()
    cur.execute("""
        SELECT COUNT(*) AS fail_count FROM (
            SELECT CASE WHEN COUNT(*) = 0 THEN 1 ELSE 0 END AS failed FROM FACT_SALES
            UNION ALL
            SELECT CASE WHEN COUNT(*) > 0 THEN 1 ELSE 0 END
              FROM FACT_SALES WHERE customer_sk IS NULL
        ) WHERE failed = 1
    """)
    fail_count = cur.fetchone()[0]
    if fail_count > 0:
        raise ValueError(f"DQ FAILED: {fail_count} check(s) did not pass. Pipeline halted.")
    print("All DQ checks passed.")
```

---

## 8. Project File & Folder Structure

```
retail_sales_pipeline/
│
├── dags/
│   └── retail_pipeline_dag.py
│
├── spark_jobs/
│   ├── common/
│   │   ├── __init__.py
│   │   ├── spark_session.py          # SparkSession factory
│   │   ├── schema.py                 # raw_schema definition
│   │   └── snowflake_utils.py        # write_to_snowflake() helper
│   ├── clean_job.py
│   ├── dim_customers_job.py
│   ├── dim_products_job.py
│   ├── dim_stores_job.py
│   ├── dim_time_job.py
│   ├── dim_payments_job.py
│   ├── dim_geolocation_job.py
│   └── fact_sales_job.py
│
├── sql/
│   ├── ddl/
│   │   ├── create_staging_tables.sql
│   │   ├── create_dim_tables.sql
│   │   └── create_fact_table.sql
│   ├── merge/
│   │   ├── merge_dim_customers.sql
│   │   ├── merge_dim_products.sql
│   │   ├── merge_dim_stores.sql
│   │   ├── merge_dim_time.sql
│   │   ├── merge_dim_payments.sql
│   │   ├── merge_dim_geolocation.sql
│   │   └── merge_fact_sales.sql
│   └── dq_checks.sql
│
├── configs/
│   ├── snowflake_config.yaml         # connection params (never commit passwords!)
│   └── pipeline_config.yaml          # HDFS paths, schedule, dataset location
│
├── tests/
│   ├── test_clean_job.py
│   ├── test_dim_builders.py
│   └── test_fact_builder.py
│
├── logs/                             # Airflow task logs — add to .gitignore
│
├── requirements.txt
├── .env                              # secrets (never commit this file)
├── .gitignore
└── README.md
```

---

## 9. Execution Flow — Step by Step

```
Step 1:  Download the dataset
         kaggle datasets download -d vivek468/superstore-dataset-final
         unzip superstore-dataset-final.zip -d ~/data/

Step 2:  Format the HDFS namenode (first time only — never repeat on live cluster)
         hdfs namenode -format

Step 3:  Start Hadoop services
         $HADOOP_HOME/sbin/start-dfs.sh
         $HADOOP_HOME/sbin/start-yarn.sh
         # Verify: http://localhost:9870  (HDFS NameNode UI)
         #         http://localhost:8088  (YARN ResourceManager UI)

Step 4:  Create HDFS directories
         hdfs dfs -mkdir -p /retail/raw /retail/staging /retail/processed

Step 5:  Push raw CSV to HDFS
         hdfs dfs -put ~/data/Sample_Superstore.csv /retail/raw/

Step 6:  Run Snowflake DDL to create all tables
         snowsql -a <account> -u <user> -f sql/ddl/create_staging_tables.sql
         snowsql -a <account> -u <user> -f sql/ddl/create_dim_tables.sql
         snowsql -a <account> -u <user> -f sql/ddl/create_fact_table.sql

Step 7:  Initialize Airflow
         export AIRFLOW_HOME=~/airflow
         airflow db init
         airflow users create \
           --username admin --password admin \
           --firstname A --lastname B \
           --role Admin --email admin@example.com

Step 8:  Configure Airflow connections
         airflow connections add spark_default \
           --conn-type spark --conn-host yarn --conn-port 8032
         # Add Snowflake connection via Airflow UI (Admin → Connections)

Step 9:  Start Airflow
         airflow webserver --port 8080 &
         airflow scheduler &
         # Open: http://localhost:8080

Step 10: Enable the DAG
         # In the Airflow UI, toggle retail_sales_pipeline to ON

Step 11: Trigger a manual test run
         airflow dags trigger retail_sales_pipeline
         # Watch the task graph colour up green in the UI

Step 12: Monitor Spark jobs (while a job is running)
         # Spark UI:    http://localhost:4040
         # YARN apps:  http://localhost:8088/cluster/apps

Step 13: Verify staging tables in Snowflake
         SELECT COUNT(*) FROM RETAIL_DB.RETAIL_DW.STG_FACT_SALES;
         -- Should match the row count logged by the Spark job

Step 14: Run the MERGE statements
         snowsql -a <account> -u <user> -f sql/merge/merge_fact_sales.sql
         -- (Airflow does this automatically via SnowflakeOperator in production)

Step 15: Query the star schema to confirm correctness
         SELECT
           c.customer_name,
           p.product_name,
           t.year,
           SUM(f.total_sale_amount) AS total_revenue
         FROM RETAIL_DB.RETAIL_DW.FACT_SALES f
         JOIN DIM_CUSTOMERS  c ON f.customer_sk = c.customer_sk
         JOIN DIM_PRODUCTS   p ON f.product_sk  = p.product_sk
         JOIN DIM_TIME       t ON f.time_sk     = t.date_sk
         GROUP BY 1, 2, 3
         ORDER BY total_revenue DESC
         LIMIT 20;

Step 16: Connect a BI tool
         Use the Snowflake native connector in Tableau / Metabase / Power BI.
         Point it at RETAIL_DB → RETAIL_DW → FACT_SALES + dim tables.
```

---

## 10. Common Pitfalls & How to Avoid Them

### Pitfall 1 — Using `inferSchema=true` on the raw CSV

**What happens:** Spark reads the entire file twice, misclassifies numeric strings as strings, and `discount=0.15` silently becomes `"0.15"`, breaking all downstream arithmetic.

**Fix:** Always define `raw_schema` explicitly as shown in Section 3. This is the single most common cause of type errors in student pipelines.

---

### Pitfall 2 — Formatting the HDFS namenode more than once

**What happens:** Running `hdfs namenode -format` on an existing cluster wipes all data and generates a new cluster ID, causing the datanode to refuse to connect (version mismatch).

**Fix:** Format exactly once on a fresh installation. If you need to reset: delete the namenode and datanode data directories, then format.

---

### Pitfall 3 — YARN killing Spark executors due to memory limits

**What happens:** On a laptop with 8 GB RAM, YARN's default virtual memory check often kills Spark containers mid-job, causing tasks to fail with `Container killed by YARN for exceeding memory limits`.

**Fix:** Add `yarn.nodemanager.vmem-check-enabled=false` to `yarn-site.xml` for local development. Keep `spark.executor.memory` at 2g or below. Set `spark.sql.shuffle.partitions=8` — the default of 200 creates wasteful tiny tasks on a small dataset.

---

### Pitfall 4 — Enabling `catchup=True` on the Airflow DAG at first run

**What happens:** Airflow will queue one DAG run for every day between `start_date` and today. With `start_date=2024-01-01`, that's hundreds of queued runs that will consume all resources and fill your logs with failures.

**Fix:** Always set `catchup=False` on student projects. If you want to re-process a specific historical date, trigger a manual run with `airflow dags trigger --exec-date` instead.

---

### Pitfall 5 — Writing directly to Snowflake final tables from Spark

**What happens:** If the Spark job crashes halfway through writing, the final production table is left in a partial or inconsistent state with no clean way to recover.

**Fix:** Always use the staging-then-MERGE pattern described in Section 5. Spark writes to `STG_*` tables with `.mode("overwrite")` — a fresh complete snapshot every time. The `MERGE INTO` only runs after Spark completes successfully, keeping the final tables consistent.

---

### Pitfall 6 — Using non-deterministic surrogate keys (`monotonically_increasing_id()`)

**What happens:** `monotonically_increasing_id()` produces different numbers depending on the number of Spark partitions at runtime. On re-runs, the same customer gets a different `customer_sk`, breaking all joins between the fact table and dimension tables.

**Fix:** Use hash-based surrogate keys as shown in Section 4c. `F.abs(F.hash(col("customer_id")))` produces the same integer for the same input on every run, making the pipeline fully idempotent.

---

### Pitfall 7 — Silently ignoring null surrogate keys in the fact table

**What happens:** If a dimension join fails (e.g., a `postal_code` in the raw data doesn't match anything in `dim_geolocation`), the resulting `geo_sk` is null. The fact row is written to Snowflake and appears to load successfully, but the row is useless for any dimensional analysis and will silently corrupt aggregations.

**Fix:** After building `fact_sales`, always assert that no surrogate key column contains nulls before writing. Raise a `ValueError` and halt the job if the count is > 0. Fail loudly at the source, not silently at query time.

---

*End of implementation plan.*
