"""
Data cleaning job with comprehensive metrics and logging.
Supports both HDFS and local file paths.
"""
from pyspark.sql.functions import col, trim, upper, to_date, when, lit, coalesce
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).parent.parent))

from common.spark_session import get_spark_session, stop_spark_session
from common.schema import RAW_SALES_SCHEMA
from common.logging_config import setup_logger
import os


def calculate_null_stats(df, columns: list) -> dict:
    total = df.count()
    null_stats = {}
    for c in columns:
        null_count = df.filter(col(c).isNull()).count()
        null_stats[c] = {
            "null_count": null_count,
            "null_percentage": (null_count / total * 100) if total > 0 else 0
        }
    return null_stats


def clean_dataframe(df, logger):
    metrics = {
        "initial_rows": df.count(),
        "transformations": [],
        "quality_issues": []
    }

    df = df.dropna(how="all")
    metrics["transformations"].append("dropped_empty_rows")

    before_dedup = df.count()
    df = df.dropDuplicates(["order_id", "product_id", "customer_name", "sales", "quantity"])
    metrics["duplicates_removed"] = before_dedup - df.count()
    metrics["transformations"].append("removed_duplicates")

    string_cols = [f.name for f in df.schema.fields if str(f.dataType) == "StringType()"]
    for c in string_cols:
        df = df.withColumn(c, trim(col(c)))
    metrics["transformations"].append("trimmed_strings")

    for c in ["segment", "category", "sub_category", "region", "ship_mode", "country", "state", "market"]:
        if c in df.columns:
            df = df.withColumn(c, upper(col(c)))
    metrics["transformations"].append("standardized_categories")

    df = df.withColumn("order_date", to_date(col("order_date"), "dd-MM-yyyy"))
    df = df.withColumn("ship_date", to_date(col("ship_date"), "dd-MM-yyyy"))

    invalid_dates = df.filter(col("order_date").isNull()).count()
    if invalid_dates > 0:
        metrics["quality_issues"].append(f"Found {invalid_dates} rows with invalid order_date")
    metrics["transformations"].append("cast_dates")

    df = df.withColumn("discount", when(col("discount").isNull(), 0.0).otherwise(col("discount")))
    df = df.withColumn("profit", when(col("profit").isNull(), 0.0).otherwise(col("profit")))
    df = df.withColumn("quantity", when(col("quantity").isNull(), 1).otherwise(col("quantity")))
    metrics["transformations"].append("filled_nulls")

    df = df.withColumn("total_sale_amount", col("sales") * col("quantity") * (1 - col("discount")))
    metrics["transformations"].append("created_derived_columns")

    before_filter = df.count()
    df = df.filter((col("sales") > 0) & (col("order_date").isNotNull()) & (col("quantity") > 0))
    metrics["invalid_rows_removed"] = before_filter - df.count()
    metrics["transformations"].append("filtered_invalid_rows")

    metrics["final_rows"] = df.count()
    metrics["null_stats"] = calculate_null_stats(
        df, ["sales", "quantity", "discount", "profit", "customer_name", "product_id"]
    )

    return df, metrics


def main():
    logger = setup_logger("clean_data")
    spark = get_spark_session(app_name="CleanSalesData")

    try:
        HDFS_RAW = os.getenv("HDFS_RAW_PATH", "/retail/raw")
        HDFS_STAGING = os.getenv("HDFS_STAGING_PATH", "/retail/staging")

        # Try local path first, then HDFS
        csv_path = os.getenv("DATASET_PATH", f"{HDFS_RAW}/superstore_sales.csv")

        logger.info(f"Reading raw data from {csv_path}")
        df_raw = spark.read \
            .option("header", "true") \
            .option("inferSchema", "false") \
            .schema(RAW_SALES_SCHEMA) \
            .csv(csv_path)

        logger.info(f"Initial row count: {df_raw.count():,}")

        df_clean, metrics = clean_dataframe(df_raw, logger)

        logger.info(f"Final row count: {metrics['final_rows']:,}")
        logger.info(f"Duplicates removed: {metrics.get('duplicates_removed', 0):,}")
        logger.info(f"Invalid rows removed: {metrics.get('invalid_rows_removed', 0):,}")

        if metrics.get("quality_issues"):
            logger.warning("Quality issues detected:")
            for issue in metrics["quality_issues"]:
                logger.warning(f"  - {issue}")

        output_path = f"{HDFS_STAGING}/cleaned_sales"
        logger.info(f"Writing cleaned data to {output_path}")

        df_clean.write.mode("overwrite").option("compression", "snappy").parquet(output_path)
        logger.info(f"Successfully written to {output_path}")

        logger.track_metric("input_rows", metrics["initial_rows"])
        logger.track_metric("output_rows", metrics["final_rows"])
        logger.track_metric("records_retained_pct",
                            round(metrics["final_rows"] / metrics["initial_rows"] * 100, 2))
        logger.log_summary()

    except Exception as e:
        logger.error(f"Cleaning job failed: {e}")
        raise
    finally:
        stop_spark_session(spark)


if __name__ == "__main__":
    main()
