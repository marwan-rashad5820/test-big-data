from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("snowflake-test") \
    .getOrCreate()
print("Spark works")