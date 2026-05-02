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
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': True,
    'email': ['data-team@company.com'],
}

with DAG(
    'retail_sales_pipeline',
    default_args=default_args,
    description='Retail Sales ETL Pipeline to Snowflake',
    schedule_interval='0 2 * * *',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['retail', 'snowflake', 'spark'],
) as dag:

    start = EmptyOperator(task_id='start')

    start_hadoop = BashOperator(
        task_id='start_hadoop',
        bash_command='$HADOOP_HOME/sbin/start-dfs.sh && $HADOOP_HOME/sbin/start-yarn.sh'
    )

    upload_to_hdfs = BashOperator(
        task_id='upload_to_hdfs',
        bash_command='hdfs dfs -put -f $DATASET_PATH /retail/raw/'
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

    merge_customers = SnowflakeOperator(
        task_id='merge_customers',
        snowflake_conn_id='snowflake_default',
        sql='scripts/snowflake/merge_customers.sql',
    )

    merge_products = SnowflakeOperator(
        task_id='merge_products',
        snowflake_conn_id='snowflake_default',
        sql='scripts/snowflake/merge_products.sql',
    )

    merge_fact = SnowflakeOperator(
        task_id='merge_fact',
        snowflake_conn_id='snowflake_default',
        sql='scripts/snowflake/merge_fact.sql',
    )

    dq_check = SnowflakeOperator(
        task_id='dq_check',
        snowflake_conn_id='snowflake_default',
        sql='scripts/snowflake/dq_checks.sql',
    )

    end = EmptyOperator(task_id='end')

    start >> start_hadoop >> upload_to_hdfs >> clean_data >> build_dimensions >> build_fact >> load_to_snowflake
    load_to_snowflake >> [merge_customers, merge_products, merge_fact] >> dq_check >> end
