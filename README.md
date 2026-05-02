# Retail Sales Pipeline - Setup Guide

## Prerequisites

- Java 11
- Python 3.8+
- Hadoop 3.3.x (HDFS + YARN)
- Spark 3.4.x
- Apache Airflow 2.8.x
- Snowflake account

## Quick Start

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Configure Environment

```bash
# Copy .env.example to .env
cp .env.example .env

# Edit .env with your credentials
# - Snowflake account details
# - HDFS paths
# - Dataset path
```

### 3. Setup Hadoop & Spark

#### Windows

```powershell
# Download winutils.exe for Hadoop
# Set JAVA_HOME, HADOOP_HOME, SPARK_HOME environment variables
# Download Snowflake JARs to %SPARK_HOME%\jars\
```

#### Linux

```bash
# Follow installation instructions in implementation.md
# Download Snowflake JARs to $SPARK_HOME/jars/
```

### 4. Initialize HDFS

```bash
# Format namenode (FIRST TIME ONLY)
hdfs namenode -format

# Start HDFS and YARN
$HADOOP_HOME/sbin/start-dfs.sh
$HADOOP_HOME/sbin/start-yarn.sh

# Create directories
hdfs dfs -mkdir -p /retail/raw /retail/staging /retail/processed
```

### 5. Setup Snowflake

Run the SQL scripts in `scripts/snowflake/`:

```sql
-- 1. Create database and schema
-- Run: setup.sql

-- 2. Create staging tables
-- Run: staging_tables.sql

-- 3. Create final tables
-- Run: final_tables.sql
```

### 6. Initialize Airflow

```bash
airflow db init
airflow users create --username admin --password admin --firstname Admin --lastname User --role Admin --email admin@example.com
```

### 7. Upload Data

```bash
hdfs dfs -put /path/to/superstore_sales.csv /retail/raw/
```

### 8. Run Pipeline

```bash
# Option 1: Via Airflow UI
# Go to http://localhost:8080 and trigger the DAG

# Option 2: Via CLI
airflow dags trigger retail_sales_pipeline

# Option 3: Run Spark jobs manually
python src/spark_jobs/clean_job.py
python src/spark_jobs/build_dimensions.py
python src/spark_jobs/build_fact.py
python src/spark_jobs/load_to_snowflake.py
```

## Project Structure

```
retail-sales-pipeline/
├── src/
│   └── spark_jobs/
│       ├── common/           # Shared utilities
│       ├── clean_job.py      # Data cleaning
│       ├── build_dimensions.py
│       ├── build_fact.py
│       └── load_to_snowflake.py
├── airflow/dags/
│   └── retail_sales_pipeline.py
├── scripts/snowflake/        # SQL scripts
├── configs/                  # Configuration files
├── tests/                    # Unit tests
└── logs/                     # Auto-generated logs
```

## Monitoring

- **Spark UI**: http://localhost:4040
- **YARN RM**: http://localhost:8088
- **Airflow UI**: http://localhost:8080

## Troubleshooting

See `implementation.md` section 13 for common issues and solutions.

## Next Steps

1. Configure data quality expectations in `src/data_quality/`
2. Set up monitoring with Prometheus (see implementation.md section 7)
3. Configure CI/CD pipeline (see implementation.md section 14)
4. Review security best practices (see implementation.md section 15)
