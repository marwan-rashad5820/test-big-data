"""
Fact table builder with broadcast joins and comprehensive validation.
"""
from pyspark.sql.functions import col, broadcast, concat_ws, lit, coalesce
from pyspark.sql import functions as F
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).parent.parent))

from common.spark_session import get_spark_session, stop_spark_session
from common.logging_config import setup_logger
import os


def main():
    """Main entry point for fact table building job."""
    logger = setup_logger("build_fact_sales")
    spark = get_spark_session(app_name="BuildFactSales")
    
    try:
        HDFS_PROCESSED = os.getenv("HDFS_PROCESSED_PATH", "/retail/processed")
        HDFS_STAGING = os.getenv("HDFS_STAGING_PATH", "/retail/staging")
        
        logger.info(f"Reading cleaned sales from {HDFS_STAGING}/cleaned_sales")
        df_fact_prep = spark.read.parquet(f"{HDFS_STAGING}/cleaned_sales")
        
        source_count = df_fact_prep.count()
        logger.info(f"Building fact table from {source_count:,} rows")
        
        logger.info("Loading dimension tables...")
        dim_customers = spark.read.parquet(f"{HDFS_PROCESSED}/dim_customers")
        dim_products = spark.read.parquet(f"{HDFS_PROCESSED}/dim_products")
        dim_time = spark.read.parquet(f"{HDFS_PROCESSED}/dim_time")
        
        for dim in [dim_customers, dim_products, dim_time]:
            dim.cache()
        
        logger.info("Cached all dimensions for joining")
        
        logger.info("Joining with dim_customers...")
        df_fact = df_fact_prep.join(
            broadcast(dim_customers.select("customer_id", "customer_sk")),
            on="customer_id", how="left"
        )
        
        logger.info("Joining with dim_products...")
        df_fact = df_fact.join(
            broadcast(dim_products.select("product_id", "product_sk")),
            on="product_id", how="left"
        )
        
        logger.info("Joining with dim_time...")
        df_fact = df_fact.join(
            broadcast(dim_time.select(col("order_date"), col("date_sk").alias("time_sk"))),
            on="order_date", how="left"
        ).drop(dim_time["order_date"])
        
        df_fact = df_fact.withColumn("store_sk", lit(1).cast("long"))
        df_fact = df_fact.withColumn("payment_sk", lit(4).cast("long"))
        df_fact = df_fact.withColumn("geo_sk", lit(1).cast("long"))
        
        df_fact = df_fact.withColumn(
            "sale_id",
            F.abs(F.hash(concat_ws("_", col("order_id"), col("product_id")))).cast("long")
        )
        
        fact_sales = df_fact.select(
            col("sale_id"),
            col("customer_sk"),
            col("product_sk"),
            col("store_sk"),
            col("time_sk"),
            col("payment_sk"),
            col("geo_sk"),
            col("quantity").alias("quantity_sold"),
            col("sales").alias("unit_price"),
            col("discount").alias("discount_amount"),
            col("total_sale_amount"),
            col("profit"),
            col("shipping_cost"),
            col("order_date").cast("timestamp").alias("sale_timestamp")
        )
        
        logger.info("Validating surrogate keys...")
        null_sk_counts = {
            "customer_sk": fact_sales.filter(col("customer_sk").isNull()).count(),
            "product_sk": fact_sales.filter(col("product_sk").isNull()).count(),
            "store_sk": fact_sales.filter(col("store_sk").isNull()).count(),
            "time_sk": fact_sales.filter(col("time_sk").isNull()).count(),
            "geo_sk": fact_sales.filter(col("geo_sk").isNull()).count(),
        }
        
        total_null_sks = sum(null_sk_counts.values())
        
        if total_null_sks > 0:
            error_msg = f"FACT TABLE: {total_null_sks} rows have null surrogate keys:\n"
            for sk_col, count in null_sk_counts.items():
                if count > 0:
                    error_msg += f"  - {sk_col}: {count:,} nulls\n"
            logger.error(error_msg)
            raise ValueError(error_msg)
        
        logger.info("Surrogate key validation: PASS (0 nulls)")
        
        logger.info("Checking for duplicate sale_ids...")
        duplicate_count = fact_sales.groupBy("sale_id").count().filter(col("count") > 1).count()
        if duplicate_count > 0:
            raise ValueError(f"FACT TABLE: {duplicate_count} duplicate sale_id values detected")
        
        logger.info("Duplicate validation: PASS (0 duplicates)")
        
        fact_count = fact_sales.count()
        
        if fact_count != source_count:
            logger.warning(
                f"Row count mismatch: source={source_count:,}, fact={fact_count:,}"
            )
        else:
            logger.info(f"Row count validation: PASS ({fact_count:,} rows)")
        
        logger.info(f"Built fact_sales: {fact_count:,} rows")
        logger.track_metric("fact_rows", fact_count)
        logger.track_metric("source_rows", source_count)
        logger.track_metric("validation_status", "PASS")
        
        output_path = f"{HDFS_PROCESSED}/fact_sales"
        num_partitions = max(8, min(32, fact_count // 500_000))
        
        logger.info(f"Writing fact_sales to {output_path}")
        
        fact_sales.coalesce(num_partitions) \
            .write \
            .mode("overwrite") \
            .option("compression", "snappy") \
            .parquet(output_path)
        
        logger.info(f"Successfully written fact_sales to {output_path}")
        logger.log_summary()
        
    except Exception as e:
        logger.error(f"Fact table build failed: {str(e)}")
        raise
    finally:
        try:
            for dim in [dim_customers, dim_products, dim_time]:
                dim.unpersist()
        except:
            pass
        stop_spark_session(spark)


if __name__ == "__main__":
    main()
