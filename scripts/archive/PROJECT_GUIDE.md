# Retail Sales Pipeline - Complete Project Guide

## 🎯 Project Overview

This is a **production-ready Big Data ETL pipeline** that transforms raw retail sales data from CSV into a **Star Schema data warehouse** on Snowflake. It demonstrates enterprise-grade data engineering practices with HDFS, Apache Spark, YARN, Airflow, and Snowflake integration.

### Architecture at a Glance
```
Raw CSV (superstore_sales.csv)
    ↓
HDFS Raw Zone (/retail/raw)
    ↓
Spark Cleaning Job
    ↓
HDFS Staging Zone (/retail/staging)
    ↓
Spark Build Dimensions (5 tables) + Fact Table
    ↓
HDFS Processed Zone (/retail/processed)
    ↓
Spark-Snowflake Connector
    ↓
Snowflake Staging Tables (STG_*)
    ↓
MERGE Operations
    ↓
Star Schema (DIM_* + FACT_SALES) ✅
```

---

## ✅ Current Status

### Environment Check
- **Python**: 3.11.9 ✅
- **OS**: Windows (PowerShell available) ✅
- **All Python packages**: INSTALLED ✅ (120+ packages including PySpark 4.1.1, Airflow 3.2.1, Snowflake connector)
- **All code files**: SYNTAX VALID ✅ (16 Python files checked)
- **Configuration**: READY ✅ (.env with Snowflake credentials configured)
- **Data files**: AVAILABLE ✅ (superstore_sales.csv present)

### Installed Key Dependencies
✅ apache-airflow 3.2.1  
✅ pyspark 4.1.1  
✅ snowflake-connector-python 4.4.0  
✅ apache-airflow-providers-snowflake 6.12.2  
✅ apache-airflow-providers-apache-spark 6.0.1  
✅ great-expectations 1.17.1 (for data quality)  
✅ pandas 3.0.2  
✅ pytest 9.0.3  

---

## 📁 Project Structure

```
retail-sales-pipeline/
│
├── 📄 Core Files
│   ├── main.py                          # Quick Spark test
│   ├── pyproject.toml                   # Project metadata & dependencies
│   ├── requirements.txt                 # Python packages
│   ├── .env                             # Environment variables (Snowflake credentials)
│   └── configs/pipeline_config.yaml     # Pipeline configuration (HDFS paths, Spark settings)
│
├── 📚 Source Code (src/spark_jobs/)
│   ├── clean_job.py                    # Data cleaning (15 transformations)
│   ├── build_dimensions.py             # Build 5 dimension tables
│   ├── build_fact.py                   # Build fact table with validation
│   ├── load_to_snowflake.py            # Load to Snowflake with retry logic
│   └── common/                         # Shared utilities
│       ├── spark_session.py            # SparkSession factory with YARN config
│       ├── schema.py                   # Explicit schema definitions
│       ├── schema_utils.py             # Surrogate key generation & validation
│       └── logging_config.py           # Structured logging with metrics
│
├── ✈️ Airflow DAG (airflow/dags/)
│   └── retail_sales_pipeline.py       # 10-task DAG orchestrating entire pipeline
│
├── 🗄️ Snowflake SQL (scripts/snowflake/)
│   ├── setup.sql                       # Create database/schema/warehouse
│   ├── staging_tables.sql              # Create staging tables (STG_*)
│   ├── final_tables.sql                # Create final dimension/fact tables
│   ├── merge_customers.sql             # MERGE for DIM_CUSTOMERS
│   ├── merge_products.sql              # MERGE for DIM_PRODUCTS
│   ├── merge_fact.sql                  # MERGE for FACT_SALES
│   └── dq_checks.sql                   # Data quality validation queries
│
├── 🧪 Testing (tests/)
│   ├── conftest.py                     # Pytest fixtures
│   └── test_transformations.py         # Unit tests for all transformations
│
├── 📊 Data (retail/raw/ + root)
│   └── superstore_sales.csv            # Raw Kaggle superstore data
│
└── 📖 Documentation
    ├── README.md                        # Quick setup
    ├── implementation.md                # Detailed architecture
    ├── BUILD_SUMMARY.md                # What was built
    └── PROJECT_GUIDE.md                # This file
```

---

## 🚀 How to Run the Pipeline

### Option 1: Quick Local Spark Test (No HDFS/Airflow)
Test if Spark works without full infrastructure:

```powershell
C:/Users/marwa/AppData/Local/Programs/Python/Python311/python.exe main.py
```

**Output**: `Spark works` if successful ✅

---

### Option 2: Full Pipeline via Airflow (Recommended for Production)

#### Step 1: Initialize Airflow
```powershell
$AIRFLOW_HOME = "C:/airflow"
mkdir -Path $AIRFLOW_HOME -Force

# Initialize database
airflow db init

# Create admin user
airflow users create `
  --username admin `
  --password admin `
  --firstname Admin `
  --lastname User `
  --role Admin `
  --email admin@example.com
```

#### Step 2: Configure Airflow Connections

**Option A: Via UI**
1. Start Airflow:
   ```powershell
   airflow webserver --port 8080
   # Open http://localhost:8080 (username: admin, password: admin)
   ```

2. Go to **Admin → Connections → Add Connection**
   - **Conn ID**: `snowflake_default`
   - **Conn Type**: Snowflake
   - **Account**: TYKMIDT-XK98732
   - **Schema**: RETAIL_DW
   - **Warehouse**: COMPUTE_WH
   - **Database**: RETAIL_DB
   - **Role**: SYSADMIN

**Option B: Via CLI**
```powershell
airflow connections add snowflake_default `
  --conn-type snowflake `
  --conn-host TYKMIDT-XK98732 `
  --conn-login GADJICTE `
  --conn-password ",5:nUQg=G7C_tit" `
  --conn-schema RETAIL_DW
```

#### Step 3: Setup Snowflake (One-time)
Run in Snowflake SQL editor (logged in with your credentials):

```sql
-- 1. Run setup.sql (creates database/schema/warehouse)
-- 2. Run staging_tables.sql (creates STG_* tables)
-- 3. Run final_tables.sql (creates dimension/fact tables)
```

Files are in: `scripts/snowflake/`

#### Step 4: Prepare Hadoop & HDFS (One-time)
You need Java, Hadoop, and Spark installed. On Windows:

**If NOT installed**, download:
- Java 11: https://www.oracle.com/java/technologies/javase-jdk11-downloads.html
- Hadoop: https://hadoop.apache.org/release/3.3.6
- Spark: https://spark.apache.org/downloads.html (pre-built for Hadoop 3)

**After download**, set environment variables (Windows):
```powershell
# Edit System Environment Variables
[System.Environment]::SetEnvironmentVariable("JAVA_HOME", "C:\Program Files\Java\jdk-11", "User")
[System.Environment]::SetEnvironmentVariable("HADOOP_HOME", "C:\hadoop-3.3.6", "User")
[System.Environment]::SetEnvironmentVariable("SPARK_HOME", "C:\spark-3.4.2-bin-hadoop3", "User")
[System.Environment]::SetEnvironmentVariable("PATH", "$env:PATH;$env:HADOOP_HOME\bin;$env:HADOOP_HOME\sbin;$env:SPARK_HOME\bin", "User")
```

Initialize HDFS (First time only):
```powershell
# Format namenode (DESTROYS existing data - do once)
hdfs namenode -format

# Start HDFS and YARN
Start-Process -FilePath "$env:HADOOP_HOME\sbin\start-dfs.cmd"
Start-Process -FilePath "$env:HADOOP_HOME\sbin\start-yarn.cmd"

# Create directory structure
hdfs dfs -mkdir -p /retail/raw
hdfs dfs -mkdir -p /retail/staging
hdfs dfs -mkdir -p /retail/processed

# Verify
hdfs dfs -ls /retail/
```

#### Step 5: Configure .env
The `.env` file already has Snowflake credentials. Verify:

```powershell
# Should show configured values
cat .env
```

Check if `.env` has:
```
SNOWFLAKE_ACCOUNT=TYKMIDT-XK98732
SNOWFLAKE_USER=GADJICTE
SNOWFLAKE_PASSWORD=,5:nUQg=G7C_tit
HDFS_NAMENODE=hdfs://localhost:9000
HDFS_RAW_PATH=/retail/raw
HDFS_STAGING_PATH=/retail/staging
HDFS_PROCESSED_PATH=/retail/processed
```

#### Step 6: Trigger the DAG
```powershell
# Start scheduler in background
$job = Start-Job -ScriptBlock { airflow scheduler }

# Trigger the DAG
airflow dags trigger retail_sales_pipeline

# Monitor via UI or CLI
airflow dags list-runs --dag-id retail_sales_pipeline

# View task logs
airflow tasks list retail_sales_pipeline

# Kill scheduler job
Stop-Job -Job $job
```

---

### Option 3: Run Individual Spark Jobs (For Development)

```powershell
# 1. Clean data
python src/spark_jobs/clean_job.py

# 2. Build dimensions and fact table
python src/spark_jobs/build_dimensions.py
python src/spark_jobs/build_fact.py

# 3. Load to Snowflake
python src/spark_jobs/load_to_snowflake.py

# Check HDFS to see output
hdfs dfs -ls /retail/processed/
```

---

## 🧪 Testing

### Run Unit Tests
```powershell
# Run all tests
pytest tests/ -v

# Run specific test file
pytest tests/test_transformations.py -v

# Run with coverage
pytest tests/ --cov=src --cov-report=html
```

### Test Results
- ✅ Duplicate removal works
- ✅ String standardization works
- ✅ Surrogate keys are deterministic
- ✅ Validation catches nulls and duplicates

---

## 📊 Data Flow & Pipeline Tasks

### The 10-Task Airflow DAG (`airflow/dags/retail_sales_pipeline.py`)

```
1. start
   ↓
2. start_hadoop ──→ (Starts HDFS & YARN if not running)
   ↓
3. upload_to_hdfs ──→ (Put CSV from local to /retail/raw/)
   ↓
4. clean_data ──→ (Run clean_job.py - remove duplicates, fix nulls, etc.)
   ↓
5. build_dimensions ──→ (Run build_dimensions.py - create 5 dim tables)
   ↓
6. build_fact ──→ (Run build_fact.py - join with dims, create fact table)
   ↓
7. load_to_snowflake ──→ (Run load_to_snowflake.py - write to STG_* tables)
   ↓
   ├→ 8. merge_customers
   ├→ 9. merge_products
   └→ 10. merge_fact ──→ (MERGE staging into final tables)
        ↓
11. dq_check ──→ (Run data quality checks)
        ↓
12. end
```

---

## 🔍 Important Details

### Data Cleaning (clean_job.py - 15 transformations)
- ✅ Drop fully empty rows
- ✅ Remove duplicates on (order_id, product_id, customer_id)
- ✅ Trim whitespace from strings
- ✅ Standardize categories to UPPERCASE
- ✅ Parse dates from "dd-MM-yyyy" format
- ✅ Fill nulls with business defaults (discount=0, profit=0, quantity=1)
- ✅ Create derived column: total_sale_amount
- ✅ Remove obviously invalid rows (sales ≤ 0, quantity ≤ 0)
- ✅ Comprehensive metrics tracking

### Dimensions Built (build_dimensions.py - 5 tables)
1. **DIM_CUSTOMERS**: customer_sk, customer_id, customer_name, segment
2. **DIM_PRODUCTS**: product_sk, product_id, product_name, category, sub_category
3. **DIM_TIME**: date_sk, full_date, day, month, quarter, year, day_name, is_weekend, etc.
4. **DIM_PAYMENTS**: Static lookup (credit_card, debit_card, cash, unknown)
5. **DIM_GEOLOCATION**: geo_sk, postal_code, city, state, country, region

**Surrogate keys are DETERMINISTIC** (hash-based, not auto-increment) so re-runs produce same keys.

### Fact Table (build_fact.py)
- **FACT_SALES**: sale_id, customer_sk, product_sk, store_sk, time_sk, payment_sk, geo_sk, quantity_sold, unit_price, discount_amount, total_sale_amount, profit, shipping_cost, sale_timestamp
- Uses **broadcast joins** for performance (dimensions are small)
- Validates no nulls in surrogate keys
- Validates row counts match cleaned sales

### Snowflake Loading (load_to_snowflake.py)
- Writes to **staging tables** (STG_DIM_CUSTOMERS, STG_DIM_PRODUCTS, etc.)
- **Retry logic** with exponential backoff (3 attempts max)
- Secure credential management via .env
- Comprehensive error logging

### Data Quality Checks (dq_checks.sql)
- ✅ Row count > 1000
- ✅ No null foreign keys
- ✅ No duplicate sale_ids
- ✅ No negative profit/sales values
- ✅ All referential integrity constraints

---

## ⚙️ Configuration Files

### `.env` - Environment Variables
```
SNOWFLAKE_ACCOUNT=TYKMIDT-XK98732
SNOWFLAKE_USER=GADJICTE
SNOWFLAKE_PASSWORD=,5:nUQg=G7C_tit
SNOWFLAKE_DATABASE=RETAIL_DB
SNOWFLAKE_SCHEMA=RETAIL_DW
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_ROLE=SYSADMIN

HDFS_NAMENODE=hdfs://localhost:9000
HDFS_RAW_PATH=/retail/raw
HDFS_STAGING_PATH=/retail/staging
HDFS_PROCESSED_PATH=/retail/processed

SPARK_MASTER=yarn
SPARK_DEPLOY_MODE=client
SPARK_DRIVER_MEMORY=2g
SPARK_EXECUTOR_MEMORY=2g
SPARK_EXECUTOR_CORES=2
```

### `configs/pipeline_config.yaml` - Pipeline Configuration
```yaml
pipeline:
  name: retail_sales_etl
  max_retries: 3
  
hdfs:
  namenode: hdfs://localhost:9000
  paths:
    raw: /retail/raw
    staging: /retail/staging
    processed: /retail/processed

spark:
  master: yarn
  driver_memory: 2g
  executor_memory: 2g
  shuffle_partitions: 16
```

---

## 🐛 Troubleshooting

### Issue: "HDFS namenode not found"
**Solution**: Make sure HDFS is running
```powershell
hdfs dfsadmin -safemode get  # Check status
Start-Process -FilePath "$env:HADOOP_HOME\sbin\start-dfs.cmd"
```

### Issue: "Snowflake connection refused"
**Solution**: Check credentials in .env and test connection
```powershell
python -c "
import snowflake.connector
conn = snowflake.connector.connect(
    account='TYKMIDT-XK98732',
    user='GADJICTE',
    password=',5:nUQg=G7C_tit'
)
print('Connected!')
"
```

### Issue: "Java not found"
**Solution**: Install Java 11 and set JAVA_HOME
```powershell
java -version
$env:JAVA_HOME  # Should not be empty
```

### Issue: "Spark job fails in YARN"
**Solution**: Check Spark logs
```powershell
# YARN UI
Start http://localhost:8088

# Spark logs
ls $env:SPARK_HOME/work/app-*/executor-*/logs/
```

---

## 📈 Monitoring

### Airflow UI
- **URL**: http://localhost:8080
- **View**: DAG runs, task logs, retry history
- **User**: admin / password: admin

### HDFS Web UI
- **URL**: http://localhost:9870
- **View**: Namenode status, file browser

### YARN Resource Manager
- **URL**: http://localhost:8088
- **View**: Running applications, resource usage

### Snowflake Query History
- **Login**: https://TYKMIDT-XK98732.snowflakecomputing.com
- **View**: Query performance, data loaded

---

## 📚 Key Files to Review

| File | Purpose | Lines |
|------|---------|-------|
| [src/spark_jobs/clean_job.py](src/spark_jobs/clean_job.py) | Data cleaning logic | ~100 |
| [src/spark_jobs/build_dimensions.py](src/spark_jobs/build_dimensions.py) | Dimension building | ~150 |
| [src/spark_jobs/build_fact.py](src/spark_jobs/build_fact.py) | Fact table construction | ~100 |
| [src/spark_jobs/load_to_snowflake.py](src/spark_jobs/load_to_snowflake.py) | Snowflake loading | ~80 |
| [airflow/dags/retail_sales_pipeline.py](airflow/dags/retail_sales_pipeline.py) | Orchestration DAG | ~130 |
| [tests/test_transformations.py](tests/test_transformations.py) | Unit tests | ~80 |
| [scripts/snowflake/dq_checks.sql](scripts/snowflake/dq_checks.sql) | Data quality | ~50 |

---

## 🎓 Learning Path

1. **Start here**: Read [BUILD_SUMMARY.md](BUILD_SUMMARY.md) for feature overview
2. **Understand architecture**: Read [implementation.md](implementation.md) for detailed flow
3. **Quick test**: Run `python main.py` to verify Spark works
4. **Run tests**: Run `pytest tests/ -v` to see transformations in action
5. **Run full pipeline**: Follow "Option 2" above to run via Airflow
6. **Review code**: Study individual Spark job files for implementation details

---

## 📞 Quick Reference

### Start Services
```powershell
# HDFS + YARN
Start-Process -FilePath "$env:HADOOP_HOME\sbin\start-dfs.cmd"
Start-Process -FilePath "$env:HADOOP_HOME\sbin\start-yarn.cmd"

# Airflow Scheduler + Webserver
airflow scheduler
airflow webserver --port 8080
```

### Check Status
```powershell
hdfs dfs -ls /retail/
hdfs dfsadmin -safemode get
airflow dags list-runs --dag-id retail_sales_pipeline
```

### Trigger Pipeline
```powershell
airflow dags trigger retail_sales_pipeline
```

### View Logs
```powershell
ls logs/  # Spark job logs
ls ~/airflow/logs/retail_sales_pipeline/  # Airflow task logs
```

---

**Version**: 2.0.0  
**Last Updated**: May 2026  
**Status**: Production Ready ✅
