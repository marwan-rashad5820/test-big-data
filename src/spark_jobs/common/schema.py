"""
Explicit schema definitions for all data sources.
NEVER use inferSchema in production.
"""
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, DateType, TimestampType
)

RAW_SALES_SCHEMA = StructType([
    StructField("order_id",       StringType(),   True),
    StructField("order_date",     StringType(),   True),
    StructField("ship_date",      StringType(),   True),
    StructField("ship_mode",      StringType(),   True),
    StructField("customer_name",  StringType(),   True),
    StructField("segment",        StringType(),   True),
    StructField("state",          StringType(),   True),
    StructField("country",        StringType(),   True),
    StructField("market",         StringType(),   True),
    StructField("region",         StringType(),   True),
    StructField("product_id",     StringType(),   True),
    StructField("category",       StringType(),   True),
    StructField("sub_category",   StringType(),   True),
    StructField("product_name",   StringType(),   True),
    StructField("sales",          DoubleType(),   True),
    StructField("quantity",       IntegerType(),  True),
    StructField("discount",       DoubleType(),   True),
    StructField("profit",         DoubleType(),   True),
    StructField("shipping_cost",  DoubleType(),   True),
    StructField("order_priority", StringType(),   True),
    StructField("year",           IntegerType(),  True),
])


def validate_schema(df, expected_schema: StructType, source_name: str) -> None:
    """
    Validate DataFrame schema matches expected schema.
    """
    actual_fields = {(f.name, str(f.dataType)) for f in df.schema.fields}
    expected_fields = {(f.name, str(f.dataType)) for f in expected_schema.fields}
    
    missing = expected_fields - actual_fields
    extra = actual_fields - expected_fields
    
    if missing or extra:
        error_msg = f"Schema mismatch in {source_name}:\n"
        if missing:
            error_msg += f"  Missing fields: {missing}\n"
        if extra:
            error_msg += f"  Extra fields: {extra}\n"
        raise ValueError(error_msg)
