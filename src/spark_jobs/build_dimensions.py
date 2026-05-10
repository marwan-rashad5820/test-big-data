"""
Dimension builder jobs with broadcast join optimization and comprehensive validation.
"""
from pyspark.sql.functions import col, year, month, dayofmonth, dayofweek, quarter, weekofyear, date_format, concat_ws, lit, coalesce
from pyspark.sql import functions as F
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).parent.parent))

from common.spark_session import get_spark_session, stop_spark_session
from common.logging_config import setup_logger
from common.schema_utils import add_surrogate_key, validate_no_nulls, validate_no_duplicates
import os


def build_dim_customers(df, logger):
    """Build customer dimension table."""
    logger.info("Building dim_customers...")
    
    # Using customer_name since customer_id is missing
    dim_customers = df \
        .select("customer_name", "segment") \
        .dropDuplicates(["customer_name"])
    
    dim_customers, _ = add_surrogate_key(
        dim_customers, "customer_sk", ["customer_name"]
    )
    
    dim_customers = dim_customers.select(
        "customer_sk", "customer_name", "segment"
    )
    
    validate_no_nulls(dim_customers, ["customer_sk"], "dim_customers")
    validate_no_duplicates(dim_customers, ["customer_sk"], "dim_customers")
    
    row_count = dim_customers.count()
    logger.info(f"Built dim_customers: {row_count:,} rows")
    return dim_customers


def build_dim_products(df, logger):
    """Build product dimension table."""
    logger.info("Building dim_products...")
    
    dim_products = df \
        .select("product_id", "product_name", "category", "sub_category") \
        .dropDuplicates(["product_id"])
    
    dim_products, _ = add_surrogate_key(
        dim_products, "product_sk", ["product_id"]
    )
    
    dim_products = dim_products.select(
        "product_sk", "product_id", "product_name", "category", "sub_category"
    )
    
    validate_no_nulls(dim_products, ["product_sk"], "dim_products")
    validate_no_duplicates(dim_products, ["product_sk"], "dim_products")
    
    row_count = dim_products.count()
    logger.info(f"Built dim_products: {row_count:,} rows")
    return dim_products


def build_dim_time(df, logger):
    """Build time dimension table with comprehensive date attributes."""
    logger.info("Building dim_time...")
    
    dim_time = df.select("order_date").dropDuplicates(["order_date"])
    dim_time = dim_time.filter(col("order_date").isNotNull())
    
    dim_time = dim_time \
        .withColumn("date_sk", F.abs(F.hash(col("order_date").cast("string"))).cast("long")) \
        .withColumn("full_date", col("order_date")) \
        .withColumn("day", dayofmonth(col("order_date"))) \
        .withColumn("month", month(col("order_date"))) \
        .withColumn("quarter", quarter(col("order_date"))) \
        .withColumn("year", year(col("order_date"))) \
        .withColumn("day_of_week", dayofweek(col("order_date"))) \
        .withColumn("week_of_year", weekofyear(col("order_date"))) \
        .withColumn("month_name", date_format(col("order_date"), "MMMM")) \
        .withColumn("day_name", date_format(col("order_date"), "EEEE")) \
        .withColumn("is_weekend", (dayofweek(col("order_date")).isin([1, 7])).cast("boolean")) \
        .withColumn("is_month_start", (dayofmonth(col("order_date")) == 1).cast("boolean")) \
        .withColumn("is_year_start",
                   ((month(col("order_date")) == 1) & (dayofmonth(col("order_date")) == 1)).cast("boolean"))
    
    dim_time = dim_time.select(
        "date_sk", "full_date", "day", "month", "quarter", "year",
        "day_of_week", "week_of_year", "month_name", "day_name",
        "is_weekend", "is_month_start", "is_year_start"
    )
    
    validate_no_nulls(dim_time, ["date_sk"], "dim_time")
    validate_no_duplicates(dim_time, ["date_sk"], "dim_time")
    
    row_count = dim_time.count()
    logger.info(f"Built dim_time: {row_count:,} rows")
    return dim_time


def build_dim_payments(spark, logger):
    """Build payment dimension table (static placeholder)."""
    logger.info("Building dim_payments (static)...")
    
    payment_rows = [
        (1, "CREDIT_CARD"),
        (2, "DEBIT_CARD"),
        (3, "CASH"),
        (4, "UNKNOWN"),
    ]
    dim_payments = spark.createDataFrame(payment_rows, ["payment_sk", "payment_method"])
    
    row_count = dim_payments.count()
    logger.info(f"Built dim_payments: {row_count:,} rows")
    return dim_payments


def build_dim_geolocation(df, logger):
    """Build geolocation dimension table."""
    logger.info("Building dim_geolocation...")
    
    # Using state, country, market since postal_code and city are missing
    dim_geolocation = df \
        .select("state", "country", "market", "region") \
        .dropDuplicates(["state", "country", "market"])
    
    dim_geolocation, _ = add_surrogate_key(
        dim_geolocation, "geo_sk", ["state", "country", "market"]
    )
    
    dim_geolocation = dim_geolocation.select(
        "geo_sk", "state", "country", "market", "region"
    )
    
    validate_no_nulls(dim_geolocation, ["geo_sk"], "dim_geolocation")
    validate_no_duplicates(dim_geolocation, ["geo_sk"], "dim_geolocation")
    
    row_count = dim_geolocation.count()
    logger.info(f"Built dim_geolocation: {row_count:,} rows")
    return dim_geolocation


def main():
    """Main entry point for dimension building job."""
    logger = setup_logger("build_dimensions")
    spark = get_spark_session(app_name="BuildDimensions")
    
    try:
        HDFS_STAGING = os.getenv("HDFS_STAGING_PATH", "/retail/staging")
        HDFS_PROCESSED = os.getenv("HDFS_PROCESSED_PATH", "/retail/processed")
        
        logger.info(f"Reading cleaned data from {HDFS_STAGING}/cleaned_sales")
        df_clean = spark.read.parquet(f"{HDFS_STAGING}/cleaned_sales")
        
        df_clean.cache()
        logger.info(f"Cached {df_clean.count():,} rows for dimension building")
        
        dimensions = {
            "dim_customers": build_dim_customers(df_clean, logger),
            "dim_products": build_dim_products(df_clean, logger),
            "dim_time": build_dim_time(df_clean, logger),
            "dim_payments": build_dim_payments(spark, logger),
            "dim_geolocation": build_dim_geolocation(df_clean, logger),
        }
        
        for dim_name, dim_df in dimensions.items():
            output_path = f"{HDFS_PROCESSED}/{dim_name}"
            row_count = dim_df.count()
            num_partitions = max(1, min(4, row_count // 100_000))
            
            logger.info(f"Writing {dim_name} to {output_path}")
            
            dim_df.coalesce(num_partitions) \
                .write \
                .mode("overwrite") \
                .option("compression", "snappy") \
                .parquet(output_path)
            
            logger.info(f"Successfully written {dim_name}")
            logger.track_metric(f"{dim_name}_rows", row_count)
        
        logger.info("All dimensions built and written successfully")
        logger.log_summary()
        
    except Exception as e:
        logger.error(f"Dimension build failed: {str(e)}")
        raise
    finally:
        df_clean.unpersist()
        stop_spark_session(spark)


if __name__ == "__main__":
    main()
