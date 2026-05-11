"""
Retail Sales - Simple Full Pipeline Run DAG
Triggers the complete pipeline via run_full_pipeline.py.
"""
import os
from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator

PROJECT_ROOT = '/opt/airflow/project'

default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'retries': 1,
}

with DAG(
    dag_id='run_full_pipeline',
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['retail', 'manual'],
    description='Run the full retail sales pipeline (Spark local + Snowflake)',
) as dag:

    start = EmptyOperator(task_id='start')

    run_pipeline = BashOperator(
        task_id='run_pipeline_script',
        bash_command=(
            f'cd {PROJECT_ROOT} && '
            'export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 && '
            'export PYSPARK_PYTHON=/usr/local/bin/python && '
            'export PYSPARK_DRIVER_PYTHON=/usr/local/bin/python && '
            'python run_full_pipeline.py'
        ),
    )

    end = EmptyOperator(task_id='end')

    start >> run_pipeline >> end
