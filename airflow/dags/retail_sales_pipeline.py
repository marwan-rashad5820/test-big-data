"""
Retail Sales ETL Pipeline DAG - YARN/HDFS mode
Orchestrates the complete pipeline using SparkSubmitOperator and SnowflakeOperator.
Requires HDFS + YARN infrastructure (WSL2 or Linux).
NOTE: This DAG requires apache-airflow-providers-apache-spark and
apache-airflow-providers-snowflake to be installed.
"""
import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.models import Variable

PROJECT_ROOT = Variable.get('project_root', default_var='/opt/airflow/project')

default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'retail_sales_yarn_pipeline',
    default_args=default_args,
    description='Retail Sales ETL Pipeline to Snowflake (YARN/HDFS)',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['retail', 'snowflake', 'spark', 'yarn'],
) as dag:

    start = EmptyOperator(task_id='start')

    upload_to_hdfs = BashOperator(
        task_id='upload_to_hdfs',
        bash_command=(
            'cd {{ params.project_root }} && '
            'hdfs dfs -mkdir -p /retail/raw && '
            'hdfs dfs -put -f superstore_sales.csv /retail/raw/'
        ),
        params={'project_root': PROJECT_ROOT},
    )

    clean_data = BashOperator(
        task_id='clean_data',
        bash_command=(
            'cd {{ params.project_root }} && '
            'export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 && '
            'spark-submit --master yarn --deploy-mode client '
            'src/spark_jobs/clean_job.py'
        ),
        params={'project_root': PROJECT_ROOT},
    )

    build_dimensions = BashOperator(
        task_id='build_dimensions',
        bash_command=(
            'cd {{ params.project_root }} && '
            'export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 && '
            'spark-submit --master yarn --deploy-mode client '
            'src/spark_jobs/build_dimensions.py'
        ),
        params={'project_root': PROJECT_ROOT},
    )

    build_fact = BashOperator(
        task_id='build_fact',
        bash_command=(
            'cd {{ params.project_root }} && '
            'export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 && '
            'spark-submit --master yarn --deploy-mode client '
            'src/spark_jobs/build_fact.py'
        ),
        params={'project_root': PROJECT_ROOT},
    )

    load_to_snowflake = BashOperator(
        task_id='load_to_snowflake',
        bash_command=(
            'cd {{ params.project_root }} && '
            'export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 && '
            'spark-submit --master yarn --deploy-mode client '
            'src/spark_jobs/load_to_snowflake.py'
        ),
        params={'project_root': PROJECT_ROOT},
    )

    end = EmptyOperator(task_id='end')

    start >> upload_to_hdfs >> clean_data >> build_dimensions >> build_fact >> load_to_snowflake >> end
