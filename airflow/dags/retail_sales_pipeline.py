"""
Retail Sales ETL Pipeline DAG

This DAG orchestrates the complete ETL pipeline:
1. Start HDFS/YARN
2. Upload raw data to HDFS
3. Clean data with Spark
4. Build dimension tables
5. Build fact table
6. Load to Snowflake staging
7. Run MERGE statements
8. Data quality checks
"""
import os
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from datetime import datetime, timedelta

# Project root: two levels up from airflow/dags/
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))

default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'retail_sales_pipeline',
    default_args=default_args,
    description='Retail Sales ETL Pipeline to Snowflake',
    schedule='0 2 * * *',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['retail', 'snowflake', 'spark'],
    # Allow Jinja to find SQL files relative to the project root
    template_searchpath=[PROJECT_ROOT],
) as dag:

    start = EmptyOperator(task_id='start')

    start_hadoop = BashOperator(
        task_id='start_hadoop',
        # Idempotent: only starts services if they aren't already running.
        # start-dfs.sh / start-yarn.sh exit 1 when daemons are already up,
        # so we check liveness first and skip the start when not needed.
        bash_command=(
            'export HDFS_NAMENODE_USER=$(whoami) '
            '&& export HDFS_DATANODE_USER=$(whoami) '
            '&& export HDFS_SECONDARYNAMENODE_USER=$(whoami) '
            '&& export YARN_RESOURCEMANAGER_USER=$(whoami) '
            '&& export YARN_NODEMANAGER_USER=$(whoami) '
            '&& (hdfs dfsadmin -safemode get > /dev/null 2>&1 '
            '    && echo "HDFS already running, skipping start-dfs.sh" '
            '    || $HADOOP_HOME/sbin/start-dfs.sh) '
            '&& (yarn node -list > /dev/null 2>&1 '
            '    && echo "YARN already running, skipping start-yarn.sh" '
            '    || $HADOOP_HOME/sbin/start-yarn.sh) '
        ),
    )

    upload_to_hdfs = BashOperator(
        task_id='upload_to_hdfs',
        bash_command='cd "{{ params.project_root }}" && hdfs dfs -mkdir -p /retail/raw && hdfs dfs -put -f superstore_sales.csv /retail/raw/',
        params={'project_root': PROJECT_ROOT},
    )

    clean_data = SparkSubmitOperator(
        task_id='clean_data',
        application='src/spark_jobs/clean_job.py',
        conn_id='spark_default',
        verbose=True,
        conf={
            'spark.submit.deployMode': 'client',
        }
    )

    build_dimensions = SparkSubmitOperator(
        task_id='build_dimensions',
        application='src/spark_jobs/build_dimensions.py',
        conn_id='spark_default',
    )

    build_fact = SparkSubmitOperator(
        task_id='build_fact',
        application='src/spark_jobs/build_fact.py',
        conn_id='spark_default',
    )

    load_to_snowflake = SparkSubmitOperator(
        task_id='load_to_snowflake',
        application='src/spark_jobs/load_to_snowflake.py',
        conn_id='spark_default',
    )

    merge_customers = SQLExecuteQueryOperator(
        task_id='merge_customers',
        conn_id='snowflake_default',
        sql='scripts/snowflake/merge_customers.sql',
    )

    merge_products = SQLExecuteQueryOperator(
        task_id='merge_products',
        conn_id='snowflake_default',
        sql='scripts/snowflake/merge_products.sql',
    )

    merge_fact = SQLExecuteQueryOperator(
        task_id='merge_fact',
        conn_id='snowflake_default',
        sql='scripts/snowflake/merge_fact.sql',
    )

    dq_check = SQLExecuteQueryOperator(
        task_id='dq_check',
        conn_id='snowflake_default',
        sql='scripts/snowflake/dq_checks.sql',
    )

    end = EmptyOperator(task_id='end')

    start >> start_hadoop >> upload_to_hdfs >> clean_data >> build_dimensions >> build_fact >> load_to_snowflake
    load_to_snowflake >> [merge_customers, merge_products, merge_fact] >> dq_check >> end
