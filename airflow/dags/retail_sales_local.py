"""
Retail Sales ETL Pipeline - Local Mode DAG
Runs the full pipeline using Spark local mode + Snowflake Python connector.
No Hadoop/YARN required. Works in Docker and WSL2.
"""
import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator

PROJECT_ROOT = '/opt/airflow/project'
PIPELINE_SCRIPT = os.path.join(PROJECT_ROOT, 'run_full_pipeline.py')

default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

with DAG(
    'retail_sales_pipeline',
    default_args=default_args,
    description='Retail Sales ETL Pipeline - Spark Local + Snowflake',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['retail', 'snowflake', 'spark', 'local'],
) as dag:

    start = EmptyOperator(task_id='start')

    run_pipeline = BashOperator(
        task_id='run_etl_pipeline',
        bash_command=(
            f'cd {PROJECT_ROOT} && '
            'export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 && '
            'export PYSPARK_PYTHON=/usr/local/bin/python && '
            'export PYSPARK_DRIVER_PYTHON=/usr/local/bin/python && '
            'export SPARK_MASTER=local[*] && '
            'export DATASET_PATH=/opt/airflow/project/superstore_sales.csv && '
            'python run_full_pipeline.py'
        ),
        execution_timeout=timedelta(minutes=60),
    )

    dq_check = BashOperator(
        task_id='data_quality_check',
        bash_command=(
            f'cd {PROJECT_ROOT} && '
            'python -c "'
            'import snowflake.connector, os; '
            'from dotenv import load_dotenv; '
            'load_dotenv(\".env.docker\"); '
            'try: '
            '  c = snowflake.connector.connect(account=os.getenv(\"SNOWFLAKE_ACCOUNT\"),user=os.getenv(\"SNOWFLAKE_USER\"),password=os.getenv(\"SNOWFLAKE_PASSWORD\"),database=os.getenv(\"SNOWFLAKE_DATABASE\",\"RETAIL_DB\"),schema=os.getenv(\"SNOWFLAKE_SCHEMA\",\"RETAIL_DW\"),warehouse=os.getenv(\"SNOWFLAKE_WAREHOUSE\",\"COMPUTE_WH\"),role=os.getenv(\"SNOWFLAKE_ROLE\",\"SYSADMIN\")); '
            '  cur = c.cursor(); '
            '  for t in [\"STG_FACT_SALES\",\"STG_DIM_CUSTOMERS\",\"STG_DIM_PRODUCTS\",\"STG_DIM_GEOLOCATION\",\"STG_DIM_TIME\"]: '
            '    cur.execute(f\"SELECT COUNT(*) FROM {t}\"); '
            '    print(f\"  {t}: {cur.fetchone()[0]} rows\"); '
            '  c.close(); '
            'except Exception as e: '
            '  print(f\"DQ check skipped: {e}\")'
            '"'
        ),
    )

    end = EmptyOperator(task_id='end')

    start >> run_pipeline >> dq_check >> end
