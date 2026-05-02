"""
Pytest configuration and fixtures.
"""
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """Create a Spark session for all tests in the session."""
    spark = SparkSession.builder \
        .master("local[2]") \
        .appName("retail-sales-tests") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.sql.adaptive.enabled", "false") \
        .getOrCreate()
    
    yield spark
    
    spark.stop()
