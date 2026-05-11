"""Setup Airflow connections and variables from .env.docker.
Used inside the Docker container to bootstrap Snowflake/Spark connections.

Usage:
  python airflow/setup_airflow_windows.py --apply
"""
import os
import subprocess
import argparse
from dotenv import load_dotenv


def run(cmd, dry=True):
    print('CMD:', ' '.join(cmd))
    if not dry:
        subprocess.check_call(cmd)


def main(apply_changes: bool = False):
    project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))

    # Try .env.docker first (Docker context), then .env (local)
    env_file = os.path.join(project_root, '.env.docker')
    if not os.path.exists(env_file):
        env_file = os.path.join(project_root, '.env')
    load_dotenv(env_file)

    snow_account = os.getenv('SNOWFLAKE_ACCOUNT')
    snow_user = os.getenv('SNOWFLAKE_USER')
    snow_password = os.getenv('SNOWFLAKE_PASSWORD')
    snow_db = os.getenv('SNOWFLAKE_DATABASE')
    snow_schema = os.getenv('SNOWFLAKE_SCHEMA')
    snow_wh = os.getenv('SNOWFLAKE_WAREHOUSE')

    if not all([snow_account, snow_user, snow_password]):
        print('WARNING: Missing Snowflake credentials. Skipping connection setup.')
        return

    conn_uri = (
        f"snowflake://{snow_user}:{snow_password}@{snow_account}/"
        f"?warehouse={snow_wh}&database={snow_db}&schema={snow_schema}"
    )

    run(['airflow', 'connections', 'add', 'snowflake_default',
         '--conn-uri', conn_uri], dry=not apply_changes)

    run(['airflow', 'connections', 'add', 'spark_default',
         '--conn-type', 'spark', '--conn-host', os.getenv('SPARK_MASTER', 'local[*]')],
        dry=not apply_changes)

    run(['airflow', 'variables', 'set', 'project_root', project_root],
        dry=not apply_changes)

    print('\nDone. To execute the commands, re-run with --apply')


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--apply', action='store_true', help='Execute commands instead of dry-run')
    args = p.parse_args()
    main(apply_changes=args.apply)
