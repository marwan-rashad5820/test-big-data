"""
Reusable SparkSession factory with cross-platform configuration.
Works on Linux, WSL2, Docker containers, and native Windows.
"""
import os
from pathlib import Path
from typing import Optional, List
from pyspark.sql import SparkSession
from dotenv import load_dotenv

load_dotenv()


def _detect_spark_home() -> str:
    """Detect Spark home directory across platforms."""
    spark_home = os.getenv("SPARK_HOME")
    if spark_home:
        return spark_home
    # Common Linux/Docker paths
    for candidate in ["/opt/spark", "/usr/local/spark", "/usr/lib/spark"]:
        if Path(candidate).is_dir():
            return candidate
    return "/opt/spark"


def _find_snowflake_jars() -> List[str]:
    """Find Snowflake connector JARs in Spark jars directory or project lib."""
    jars_dir = Path(_detect_spark_home()) / "jars"
    project_lib = Path("/opt/airflow/project/lib")
    snowflake_jar_patterns = ["spark-snowflake", "snowflake-jdbc"]

    found = []
    for search_dir in [jars_dir, project_lib]:
        if not search_dir.is_dir():
            continue
        for pattern in snowflake_jar_patterns:
            matches = list(search_dir.glob(f"{pattern}*.jar"))
            if matches:
                found.append(str(matches[0]))
    return found


def get_spark_session(
    app_name: str = "RetailSalesETL",
    extra_jars: Optional[List[str]] = None,
    enable_hive: bool = False
) -> SparkSession:
    """
    Create a SparkSession with optimized settings.

    Args:
        app_name: Application name shown in Spark UI
        extra_jars: List of additional JAR paths
        enable_hive: Whether to enable Hive support

    Returns:
        Configured SparkSession instance
    """
    spark_master = os.getenv("SPARK_MASTER", "local[*]")

    builder = SparkSession.builder \
        .appName(app_name) \
        .config("spark.master", spark_master) \
        .config("spark.submit.deployMode", os.getenv("SPARK_DEPLOY_MODE", "client")) \
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g")) \
        .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY", "2g")) \
        .config("spark.executor.cores", int(os.getenv("SPARK_EXECUTOR_CORES", "2"))) \
        .config("spark.sql.shuffle.partitions", int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))) \
        .config("spark.default.parallelism", int(os.getenv("SPARK_DEFAULT_PARALLELISM", "4"))) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .config("spark.ui.showConsoleProgress", "false") \
        .config("spark.local.dir", os.getenv("SPARK_LOCAL_DIR", "/tmp/spark_local")) \
        .config("spark.sql.session.timeZone", "UTC")

    if os.getenv("HDFS_NAMENODE"):
        builder = builder.config("spark.hadoop.fs.defaultFS", os.getenv("HDFS_NAMENODE"))

    jars = _find_snowflake_jars()
    if extra_jars:
        for j in extra_jars:
            if Path(j).exists():
                jars.append(str(Path(j)))
    if jars:
        builder = builder.config("spark.jars", ",".join(jars))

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
