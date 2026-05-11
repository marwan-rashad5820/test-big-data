"""
Snowflake loader with secure credential management and retry logic.
Uses Snowflake Python connector for bulk writes (no Spark JAR dependency).
"""
import os
import time
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).parent.parent))

from dotenv import load_dotenv
from common.spark_session import get_spark_session, stop_spark_session
from common.logging_config import setup_logger

load_dotenv()

required_vars = ["SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD"]
missing = [v for v in required_vars if not os.getenv(v)]
if missing:
    raise ValueError(f"Missing required Snowflake credentials: {missing}")

import snowflake.connector
from pyspark.sql import functions as F


def write_df_to_snowflake(conn, cur, df_pd, table_name, columns, batch_size=10000):
    """Write a pandas DataFrame to a Snowflake staging table."""
    row_count = len(df_pd)

    for attempt in range(1, 4):
        try:
            logger.info(f"Writing {row_count:,} rows to {table_name} (attempt {attempt})")

            cur.execute(f'DELETE FROM {table_name}')

            col_list = ','.join(columns)
            placeholders = ','.join(['%s'] * len(columns))

            for i in range(0, row_count, batch_size):
                batch = df_pd.iloc[i:i + batch_size]
                data = [tuple(row) for row in batch[columns].itertuples(index=False, name=None)]
                cur.executemany(
                    f'INSERT INTO {table_name} ({col_list}) VALUES ({placeholders})',
                    data
                )
                pct = min(i + batch_size, row_count)
                print(f'\r  {table_name}: {pct:,}/{row_count:,} rows ({pct * 100 // row_count}%)',
                      end='', flush=True)

            print(f' OK')
            conn.commit()
            logger.info(f"Successfully wrote {row_count:,} rows to {table_name}")
            return
        except Exception as e:
            logger.warning(f"Attempt {attempt} failed: {e}")
            if attempt == 3:
                logger.error(f"All 3 attempts failed for {table_name}")
                raise
            wait_time = 2 ** attempt
            logger.info(f"Retrying in {wait_time}s...")
            time.sleep(wait_time)


def main():
    global logger
    logger = setup_logger("load_to_snowflake")
    spark = get_spark_session(app_name="LoadToSnowflake")

    try:
        HDFS_PROCESSED = os.getenv("HDFS_PROCESSED_PATH", "/retail/processed")

        conn = snowflake.connector.connect(
            account=os.getenv('SNOWFLAKE_ACCOUNT'),
            user=os.getenv('SNOWFLAKE_USER'),
            password=os.getenv('SNOWFLAKE_PASSWORD'),
            database=os.getenv('SNOWFLAKE_DATABASE'),
            schema=os.getenv('SNOWFLAKE_SCHEMA'),
            warehouse=os.getenv('SNOWFLAKE_WAREHOUSE'),
            role=os.getenv('SNOWFLAKE_ROLE'),
        )
        cur = conn.cursor()

        logger.info("Reading dimension tables from HDFS...")

        dim_customers = spark.read.parquet(f"{HDFS_PROCESSED}/dim_customers").toPandas()
        dim_products = spark.read.parquet(f"{HDFS_PROCESSED}/dim_products").toPandas()
        dim_time = spark.read.parquet(f"{HDFS_PROCESSED}/dim_time").toPandas()
        dim_geolocation = spark.read.parquet(f"{HDFS_PROCESSED}/dim_geolocation").toPandas()
        fact_sales = spark.read.parquet(f"{HDFS_PROCESSED}/fact_sales").toPandas()

        logger.info("Writing to Snowflake staging tables...")

        write_df_to_snowflake(conn, cur, dim_customers, 'STG_DIM_CUSTOMERS',
                             ['customer_sk', 'customer_name', 'segment'])

        write_df_to_snowflake(conn, cur, dim_products, 'STG_DIM_PRODUCTS',
                             ['product_sk', 'product_id', 'product_name', 'category', 'sub_category'])

        write_df_to_snowflake(conn, cur, dim_time, 'STG_DIM_TIME',
                             ['date_sk', 'full_date', 'day', 'month', 'quarter', 'year',
                              'day_of_week', 'week_of_year', 'month_name', 'day_name',
                              'is_weekend', 'is_month_start', 'is_year_start'])

        write_df_to_snowflake(conn, cur, dim_geolocation, 'STG_DIM_GEOLOCATION',
                             ['geo_sk', 'state', 'country', 'region', 'market'])

        write_df_to_snowflake(conn, cur, fact_sales, 'STG_FACT_SALES',
                             ['sale_id', 'customer_sk', 'product_sk', 'store_sk', 'time_sk',
                              'payment_sk', 'geo_sk', 'quantity_sold', 'unit_price',
                              'discount_amount', 'total_sale_amount', 'profit',
                              'shipping_cost', 'sale_timestamp'],
                             batch_size=5000)

        logger.info("All tables written to Snowflake staging successfully")

        cur.execute('SELECT COUNT(*) FROM STG_FACT_SALES')
        count = cur.fetchone()[0]
        logger.info(f"Verified STG_FACT_SALES: {count:,} rows")

        conn.close()
        logger.log_summary()

    except Exception as e:
        logger.error(f"Snowflake load failed: {e}")
        raise
    finally:
        stop_spark_session(spark)


if __name__ == "__main__":
    main()
