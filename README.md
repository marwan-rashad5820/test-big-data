# Retail Sales Pipeline

> A complete Big Data ETL pipeline that ingests raw retail sales CSV data, processes it with Apache Spark, builds a star schema data warehouse, and loads it to Snowflake. Orchestrated with Apache Airflow, runs entirely in Docker.

---

## What is this project?

This project takes raw sales data from a CSV file and automatically transforms it into a clean, queryable data warehouse in Snowflake. Think of it as an automated assembly line for data:

```
Raw CSV (Excel-like file)
   |
   v
Spark cleans the data (removes duplicates, fixes errors, standardizes formats)
   |
   v
Spark builds 4 dimension tables + 1 fact table (star schema)
   |
   v
Data is loaded into Snowflake cloud database
   |
   v
Ready for dashboards, reports, and analysis
```

---

## Key Concepts (for beginners)

| Term | What it means in plain English |
|------|-------------------------------|
| **ETL Pipeline** | A program that **E**xtracts data from a source, **T**ransforms it (cleaning, reshaping), and **L**oads it into a database |
| **Apache Spark** | A fast data processing engine that handles large datasets. Think of it as Excel on steroids for millions of rows |
| **Apache Airflow** | A scheduler that runs your pipeline on a schedule. Like Windows Task Scheduler but for data jobs |
| **Star Schema** | A way of organizing data in a database. One central "fact" table surrounded by "dimension" tables (like a star) |
| **Dimension Table** | A lookup table describing "who, what, where, when" (e.g., customers, products, dates, locations) |
| **Fact Table** | The main table containing measurements (sales amounts, quantities, profits) linked to dimensions |
| **Snowflake** | A cloud data warehouse — a database designed for analytics and reporting |
| **Docker** | A tool that packages applications in isolated "containers" so they run consistently everywhere |
| **PySpark** | The Python library for Apache Spark. Lets you write Spark code in Python |

---

## Architecture

```
                        Apache Airflow (orchestrates everything)
                                      |
          +---------------------------+---------------------------+
          |                           |                           |
   PostgreSQL DB              Spark Processing               Snowflake
   (metadata storage)     (cleaning + transformations)    (cloud warehouse)
          |                           |                           |
          +------ reads CSV ---> cleans ---> dimensions ---> loads to Snowflake
                                              + fact table
```

## Project Structure

```
retail-sales-pipeline/
|-- airflow/
|   |-- dags/                  # Airflow DAG files (pipeline definitions)
|   |   |-- retail_sales_local.py    # Main pipeline (local Spark mode - USE THIS)
|   |   |-- run_pipeline_dag.py      # Simple manual trigger pipeline
|   |   +-- retail_sales_pipeline.py # YARN/HDFS mode (advanced)
|   |-- plugins/               # Airflow plugins
|   +-- create_user.py         # Init script for admin user creation
|
|-- src/spark_jobs/            # Spark ETL code
|   |-- clean_job.py            # Step 1: Data cleaning
|   |-- build_dimensions.py     # Step 2: Build dimension tables
|   |-- build_fact.py           # Step 3: Build fact table
|   |-- load_to_snowflake.py    # Step 4: Load to Snowflake
|   +-- common/                 # Shared utilities (schema, logging, Spark session)
|
|-- scripts/snowflake/         # SQL scripts for Snowflake tables
|-- configs/                   # YAML configuration files
|-- tests/                     # Unit tests
|
|-- docker-compose.yml         # Defines all Docker services
|-- Dockerfile.airflow         # Airflow container image recipe
|-- docker-up.ps1              # One-click start (PowerShell)
|-- Makefile                   # One-click start (Linux/Mac)
|-- run_full_pipeline.py       # Standalone pipeline runner (no Airflow needed)
|-- requirements.txt           # Python dependencies
|-- .env.docker                # Docker environment variables (edit credentials here)
+-- superstore_sales.csv       # The raw sales dataset
```

**Archived legacy files** are in `scripts/archive/` — these are Windows/WSL2 native setup scripts no longer needed for Docker.

---

## Services (what runs in Docker)

| Service | Purpose | Port |
|---------|---------|------|
| **PostgreSQL** | Stores Airflow metadata (DAGs, task history, users) | 5432 |
| **Airflow API Server** | Serves the web UI at http://localhost:8081 | 8081 |
| **Airflow Scheduler** | Schedules and triggers DAG runs | - |
| **Airflow DAG Processor** | Parses DAG files and updates the database | - |

---

## Quick Start (Docker)

### Prerequisites
- **Docker Desktop** installed on your machine
- **Git** (optional, for cloning)

### 1. Start everything
```powershell
# Windows PowerShell
.\docker-up.ps1

# OR Linux/Mac/WSL2
make up
```

First build takes 5-10 minutes (downloads dependencies). Subsequent starts are instant.

### 2. Open Airflow UI
Go to **http://localhost:8081**

Login with any credentials (development mode — accepts anything).

### 3. Run the pipeline
1. Find the `retail_sales_pipeline` DAG in the list
2. Toggle the switch **ON** (unpauses the DAG)
3. Click the **Play** button (top right) → **Trigger DAG**
4. Watch the progress in the Graph or Grid view

The pipeline will:
- Read `superstore_sales.csv` (~10,000 rows of retail sales data)
- Clean the data with PySpark
- Build dimension tables (customers, products, time, geolocation)
- Build the fact table (sales transactions)
- Load everything to Snowflake
- Run data quality checks

### 4. Stop everything
```powershell
docker compose down
```

---

## How the Pipeline Works (Step by Step)

### Step 1: Data Cleaning (`src/spark_jobs/clean_job.py`)
- Reads the raw CSV file
- Removes duplicate rows
- Trims whitespace from text
- Standardizes categories to UPPERCASE
- Parses dates from `dd-MM-yyyy` format
- Fills missing numeric values with defaults
- Creates derived columns (e.g., `total_sale_amount = sales * quantity * (1 - discount)`)
- Removes obviously invalid rows (negative sales, missing dates)

**Input:** `superstore_sales.csv` (~10,000 rows)
**Output:** Cleaned dataset with ~9,900 rows

### Step 2: Build Dimensions (`src/spark_jobs/build_dimensions.py`)
Creates 4 lookup tables:

| Dimension | Contains | Example |
|-----------|----------|---------|
| `dim_customers` | Customer names and segments | "John Smith", "Consumer" |
| `dim_products` | Product IDs, names, categories | "FUR-BO-10001798", "Bush Bookcase", "Furniture" |
| `dim_time` | Date attributes | 2023-01-15, Saturday, Q1, January |
| `dim_geolocation` | Location data | California, United States, West region |

Each dimension uses **hash-based surrogate keys** — deterministic IDs that stay the same across pipeline runs.

### Step 3: Build Fact Table (`src/spark_jobs/build_fact.py`)
Creates the central `fact_sales` table by joining cleaned data with all dimensions. Each row represents one sale transaction with:
- Foreign keys to all dimensions (customer_sk, product_sk, time_sk, geo_sk)
- Measures: quantity sold, unit price, discount, total amount, profit, shipping cost

### Step 4: Load to Snowflake (`run_full_pipeline.py`)
- Connects to Snowflake using credentials from `.env.docker`
- Deletes old staging data
- Inserts dimensions and fact table in batches
- Verifies row counts after loading

### Star Schema Result
```
                    +------------------+
                    |   dim_customers   |
                    |  customer_sk (PK) |
                    |  customer_name    |
                    |  segment          |
                    +--------+---------+
                             |
                    +--------+---------+
                    |   fact_sales      |
                    |  sale_id      (PK)|
                    |  customer_sk  (FK)|
                    |  product_sk   (FK)|
                    |  time_sk      (FK)|
                    |  geo_sk       (FK)|
                    |  quantity_sold    |
                    |  total_sale_amount|
                    |  profit           |
                    +--+-----+-----+---+
                       |     |     |
          +------------+  +--+--+  +-----------+
          |               |    |               |
+---------+--------+ +----+----+--+ +---------+--------+
|  dim_products    | | dim_time    | | dim_geolocation  |
|  product_sk (PK) | | date_sk (PK)| | geo_sk (PK)      |
|  product_name    | | full_date   | | state            |
|  category        | | year        | | country          |
|  sub_category    | | month       | | region           |
+------------------+ | quarter     | +------------------+
                     +-------------+
```

---

## Configuration

### Snowflake Credentials
Edit `.env.docker` with your Snowflake account details:
```
SNOWFLAKE_ACCOUNT=your_account
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_DATABASE=RETAIL_DB
SNOWFLAKE_SCHEMA=RETAIL_DW
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
```

### Snowflake Setup (one-time)
Run the SQL scripts in `scripts/snowflake/` against your Snowflake account:
1. `setup.sql` — Creates database, schema, warehouse
2. `staging_tables.sql` — Creates staging tables (STG_*)
3. `final_tables.sql` — Creates production tables (DIM_*, FACT_SALES)

---

## Running Without Docker

If you have Python 3.11+ and Java 17 installed:
```powershell
pip install -r requirements.txt
python run_full_pipeline.py
```

This runs the entire pipeline locally without Airflow or Docker.

---

## Docker Commands Reference

| Command | What it does |
|---------|-------------|
| `docker compose up --build -d` | Build images and start all services |
| `docker compose ps` | Show running services and their status |
| `docker compose logs -f` | Follow live logs from all services |
| `docker compose down` | Stop all services (keeps database) |
| `docker compose down -v` | Stop all and DELETE database (fresh start) |
| `docker compose restart` | Restart all services |

---

## Running Tests

```powershell
# Inside the project directory (with Python and Spark installed)
pip install -r requirements.txt
pytest tests/ -v
```

---

## Adding New Dependencies

1. Add the package to `requirements.txt`
2. Rebuild: `docker compose build --no-cache`
3. Restart: `docker compose up -d`

**Important:** Do NOT add `apache-airflow` to `requirements.txt` — the base image already includes it.

---

## Troubleshooting

| Problem | Solution |
|---------|----------|
| "No DAGs found" in UI | Wait 30 seconds for the DAG processor to parse files. Refresh the page. |
| Task fails with "Connection refused" | Make sure the API server is healthy: `docker compose ps` |
| Port 8080/8081 already in use | Change the port in `docker-compose.yml` (line 83) |
| Snowflake connection fails | Check credentials in `.env.docker` and that IP is whitelisted in Snowflake |
| Docker build too slow | Subsequent builds use cached layers. First build downloads Java, Spark, JARs (~1GB) |
| Out of memory | Reduce `SPARK_DRIVER_MEMORY` in `.env.docker` to `1g` |

---

## Why This Matters (For Your Resume)

This project demonstrates:
- **Apache Spark** — distributed data processing with PySpark
- **Apache Airflow** — workflow orchestration with DAGs
- **Snowflake** — cloud data warehouse loading
- **Docker** — containerization for reproducible environments
- **Star Schema** — dimensional modeling for analytics
- **ETL Best Practices** — deterministic surrogate keys, staging tables, data quality checks
- **Python** — production-grade scripting with logging, error handling, and testing

---

## Credits

Built with: Apache Spark, Apache Airflow 3.x, PostgreSQL, Snowflake, Docker.

Dataset: [Superstore Sales](https://www.kaggle.com/datasets/vivek468/superstore-dataset-final) from Kaggle.
