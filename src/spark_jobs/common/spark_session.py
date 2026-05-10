"""
Reusable SparkSession factory with optimized configuration for YARN.
"""
import os
from pathlib import Path
from typing import Optional, List
from pyspark.sql import SparkSession
from dotenv import load_dotenv

load_dotenv()


def get_spark_session(
    app_name: str = "RetailSalesETL",
    extra_jars: Optional[List[str]] = None,
    enable_hive: bool = False
) -> SparkSession:
    """
    Create a SparkSession with optimized settings for YARN cluster mode.
    
    Args:
        app_name: Application name shown in Spark UI and YARN
        extra_jars: List of additional JAR paths
        enable_hive: Whether to enable Hive support
    
    Returns:
        Configured SparkSession instance
    """
    spark_home = os.getenv("SPARK_HOME", "C:/spark")
    
    default_jars = [
        Path(spark_home) / "jars" / "spark-snowflake_2.12-2.16.0-spark_3.4.jar",
        Path(spark_home) / "jars" / "snowflake-jdbc-3.14.4.jar",
    ]
    
    if extra_jars:
        default_jars.extend([Path(j) for j in extra_jars])
    
    jars = ",".join(str(j) for j in default_jars if j.exists())
    
    builder = SparkSession.builder \
        .appName(app_name) \
        .config("spark.master", os.getenv("SPARK_MASTER", "yarn")) \
        .config("spark.submit.deployMode", os.getenv("SPARK_DEPLOY_MODE", "client")) \
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g")) \
        .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY", "2g")) \
        .config("spark.executor.cores", int(os.getenv("SPARK_EXECUTOR_CORES", "2"))) \
        .config("spark.sql.shuffle.partitions", int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "16"))) \
        .config("spark.default.parallelism", int(os.getenv("SPARK_DEFAULT_PARALLELISM", "8"))) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .config("spark.hadoop.fs.defaultFS", os.getenv("HDFS_NAMENODE", "hdfs://localhost:9000")) \
        .config("spark.ui.showConsoleProgress", "false") \
        .config("spark.local.dir", os.getenv("SPARK_LOCAL_DIR", "/tmp/spark_local")) \
        .config("spark.sql.session.timeZone", "UTC")
    
    if jars:
        builder = builder.config("spark.jars", jars)
    
    if enable_hive:
        builder = builder.enableHiveSupport()
    
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    
    return spark


def stop_spark_session(spark: SparkSession) -> None:
    """Properly stop Spark session and release resources."""
    try:
        spark.stop()
    except Exception as e:
        print(f"Warning: Error stopping Spark session: {e}")
