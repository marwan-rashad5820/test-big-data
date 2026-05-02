"""
Unit tests for transformation functions.
"""
import pytest
from pyspark.sql import SparkSession
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))


@pytest.fixture
def spark():
    """Create a local Spark session for testing."""
    return SparkSession.builder \
        .master("local[1]") \
        .appName("test") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()


def test_clean_dataframe_removes_duplicates(spark):
    """Test that duplicate removal works correctly."""
    from spark_jobs.clean_job import clean_dataframe
    from common.logging_config import setup_logger
    
    data = [
        (1, "ORD001", "CUST001", 100.0, 2, 0.1),
        (2, "ORD001", "CUST001", 100.0, 2, 0.1),  # Duplicate
        (3, "ORD002", "CUST002", 50.0, 1, 0.0),
    ]
    df = spark.createDataFrame(data, ["row_id", "order_id", "customer_id", "sales", "quantity", "discount"])
    
    logger = setup_logger("test")
    cleaned, metrics = clean_dataframe(df, logger)
    
    assert metrics["duplicates_removed"] == 1
    assert cleaned.count() == 2


def test_clean_dataframe_standardizes_categories(spark):
    """Test that categorical values are standardized to uppercase."""
    from spark_jobs.clean_job import clean_dataframe
    from common.logging_config import setup_logger
    
    data = [("consumer",), ("Corporate",), ("HOME office",)]
    df = spark.createDataFrame(data, ["segment"])
    
    logger = setup_logger("test")
    cleaned, _ = clean_dataframe(df, logger)
    
    segments = [row.segment for row in cleaned.collect()]
    assert all(s in ["CONSUMER", "CORPORATE", "HOME OFFICE"] for s in segments)


def test_add_surrogate_key_is_deterministic(spark):
    """Test that surrogate keys are deterministic."""
    from spark_jobs.common.schema_utils import add_surrogate_key
    
    data = [("CUST001",), ("CUST002",), ("CUST001",)]
    df = spark.createDataFrame(data, ["customer_id"])
    
    df_with_sk, _ = add_surrogate_key(df, "customer_sk", ["customer_id"])
    
    rows = df_with_sk.collect()
    assert rows[0].customer_sk == rows[2].customer_sk


def test_validate_no_nulls_raises_on_nulls(spark):
    """Test that validation raises error on null values."""
    from spark_jobs.common.schema_utils import validate_no_nulls
    
    data = [(1,), (None,), (3,)]
    df = spark.createDataFrame(data, ["id"])
    
    with pytest.raises(ValueError, match="null values"):
        validate_no_nulls(df, ["id"], "test_table")


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
