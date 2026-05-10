import os
import snowflake.connector
from dotenv import load_dotenv

load_dotenv()

def run_sql_file(conn, file_path):
    print(f"Executing {file_path}...")
    with open(file_path, 'r') as f:
        sql_content = f.read()
    
    # execute_string is on the connection object, handles multiple statements
    for cur in conn.execute_string(sql_content):
        pass

def main():
    conn = snowflake.connector.connect(
        user=os.environ.get('SNOWFLAKE_USER'),
        password=os.environ.get('SNOWFLAKE_PASSWORD'),
        account=os.environ.get('SNOWFLAKE_ACCOUNT'),
        warehouse=os.environ.get('SNOWFLAKE_WAREHOUSE', 'COMPUTE_WH'),
        database=os.environ.get('SNOWFLAKE_DATABASE'),
        schema=os.environ.get('SNOWFLAKE_SCHEMA'),
        role='ACCOUNTADMIN',   # need top-level privileges for one-time setup
    )
    
    try:
        run_sql_file(conn, 'scripts/snowflake/setup.sql')
        run_sql_file(conn, 'scripts/snowflake/staging_tables.sql')
        run_sql_file(conn, 'scripts/snowflake/final_tables.sql')
        print("Successfully executed setup, staging, and final SQL scripts.")
    finally:
        conn.close()

if __name__ == '__main__':
    main()
