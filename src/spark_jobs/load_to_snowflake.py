"""
Snowflake loader with secure credential management and retry logic.
"""
import os
import time
from pathlib import Path
import sys
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).parent.parent))

from dotenv import load_dotenv
from common.spark_session import get_spark_session, stop_spark_session
from common.logging_config import setup_logger

load_dotenv()

SNOWFLAKE_OPTIONS = {
    "sfURL": os.getenv("SNOWFLAKE_ACCOUNT"),
    "sfUser": os.getenv("SNOWFLAKE_USER"),
    "sfPassword": os.getenv("SNOWFLAKE_PASSWORD"),
    "sfDatabase": os.getenv("SNOWFLAKE_DATABASE"),
    "sfSchema": os.getenv("SNOWFLAKE_SCHEMA"),
    "sfWarehouse": os.getenv("SNOWFLAKE_WAREHOUSE"),
    "sfRole": os.getenv("SNOWFLAKE_ROLE"),
}

required_vars = ["SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD"]
missing = [v for v in required_vars if not os.getenv(v)]
if missing:
    raise ValueError(f"Missing required Snowflake credentials: {missing}")


def write_to_snowflake(df, table_name: str, max_retries: int = 3) -> None:
    """
    Write DataFrame to Snowflake staging table with retry logic.
    
    Args:
        df: Spark DataFrame to write
        table_name: Target table name (will be prefixed with STG_)
        max_retries: Number of retry attempts on transient failures
    """
    staging_table = f"STG_{table_name.upper()}"
    row_count = df.count()
    
    for attempt in range(1, max_retries + 1):
        try:
            logger.info(f"Writing {row_count:,} rows to {staging_table} (attempt {attempt})")
            
            df.write \
              .format("net.snowflake.spark.snowflake") \
              .options(**SNOWFLAKE_OPTIONS) \
              .option("dbtable", staging_table) \
              .mode("overwrite") \
              .option("truncate_table", "true") \
              .option("usestagingtable", "on") \
              .save()
            
            logger.info(f"Successfully written {staging_table}")
            return
            
        except Exception as e:
            error_msg = str(e)
            logger.warning(f"Attempt {attempt} failed: {error_msg}")
            
            if attempt == max_retries:
                logger.error(f"All {max_retries} attempts failed for {staging_table}")
                raise
            
            wait_time = 2 ** attempt
            logger.info(f"Retrying in {wait_time} seconds...")
            time.sleep(wait_time)


def main():
    """Main entry point for Snowflake loading job."""
    global logger
    logger = setup_logger("load_to_snowflake")
    spark = get_spark_session(app_name="LoadToSnowflake")
    
    try:
        HDFS_PROCESSED = os.getenv("HDFS_PROCESSED_PATH", "/retail/processed")
        
        # Align schemas with Snowflake staging tables
        tables = {
            "dim_customers": spark.read.parquet(f"{HDFS_PROCESSED}/dim_customers") \
                .withColumn("customer_id", F.lit(None).cast("string")) \
                .withColumn("loaded_at", F.current_timestamp()) \
                .select("customer_sk", "customer_id", "customer_name", "segment", "loaded_at"),
            
            "dim_products": spark.read.parquet(f"{HDFS_PROCESSED}/dim_products") \
                .withColumn("loaded_at", F.current_timestamp()) \
                .select("product_sk", "product_id", "product_name", "category", "sub_category", "loaded_at"),
            
            "dim_time": spark.read.parquet(f"{HDFS_PROCESSED}/dim_time") \
                .withColumn("loaded_at", F.current_timestamp()) \
                .select("date_sk", "full_date", "day", "month", "quarter", "year", 
                        "day_of_week", "week_of_year", "month_name", "day_name", 
                        "is_weekend", "is_month_start", "is_year_start", "loaded_at"),
            
            "dim_payments": spark.read.parquet(f"{HDFS_PROCESSED}/dim_payments") \
                .withColumn("loaded_at", F.current_timestamp()) \
                .select("payment_sk", "payment_method", "loaded_at"),
            
            "dim_geolocation": spark.read.parquet(f"{HDFS_PROCESSED}/dim_geolocation") \
                .withColumn("postal_code", F.lit(None).cast("string")) \
                .withColumn("city", F.lit(None).cast("string")) \
                .withColumn("loaded_at", F.current_timestamp()) \
                .select("geo_sk", "postal_code", "city", "state", "country", "region", "loaded_at"),
            
            "fact_sales": spark.read.parquet(f"{HDFS_PROCESSED}/fact_sales") \
                .withColumn("loaded_at", F.current_timestamp()) \
                .select("sale_id", "customer_sk", "product_sk", "store_sk", "time_sk", 
                        "payment_sk", "geo_sk", "quantity_sold", "unit_price", 
                        "discount_amount", "total_sale_amount", "profit", 
                        "shipping_cost", "sale_timestamp", "loaded_at"),
        }
        
        for table_name, df in tables.items():
            write_to_snowflake(df, table_name)
            logger.track_metric(f"{table_name}_rows", df.count())
        
        logger.info("All tables written to Snowflake staging successfully")
        logger.log_summary()
        
    except Exception as e:
        logger.error(f"Snowflake load failed: {str(e)}")
        raise
    finally:
        stop_spark_session(spark)


if __name__ == "__main__":
    main()
