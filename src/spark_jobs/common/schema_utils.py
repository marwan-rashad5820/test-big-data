"""
Utility functions for schema operations and surrogate key generation.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import col
from typing import List, Tuple


def add_surrogate_key(
    df: DataFrame,
    sk_col_name: str,
    natural_key_cols: List[str]
) -> Tuple[DataFrame, any]:
    """
    Creates a stable, deterministic integer surrogate key from natural key column(s).
    
    Args:
        df: Input DataFrame
        sk_col_name: Name for the new surrogate key column
        natural_key_cols: List of column names forming the natural key
    
    Returns:
        Tuple of (DataFrame with SK added, key expression used)
    
    Why hash-based keys?
    - Deterministic: Same input always produces same SK
    - Partition-independent: Unlike monotonically_increasing_id()
    - Idempotent: Safe for re-runs and retries
    - Join-safe: Consistent across dimension and fact tables
    """
    if len(natural_key_cols) == 1:
        key_expr = col(natural_key_cols[0])
    else:
        key_expr = F.concat_ws("_", *[col(c) for c in natural_key_cols])
    
    df_with_sk = df.withColumn(
        sk_col_name,
        F.abs(F.hash(key_expr)).cast("long")
    )
    
    return df_with_sk, key_expr


def validate_no_nulls(df: DataFrame, columns: List[str], table_name: str) -> None:
    """
    Validate that specified columns have no null values.
    
    Args:
        df: DataFrame to validate
        columns: List of column names to check
        table_name: Name of table for error messages
    
    Raises:
        ValueError: If any nulls are found
    """
    for col_name in columns:
        null_count = df.filter(col(col_name).isNull()).count()
        if null_count > 0:
            raise ValueError(
                f"{table_name}: Found {null_count:,} null values in '{col_name}'"
            )


def validate_no_duplicates(
    df: DataFrame,
    key_columns: List[str],
    table_name: str
) -> None:
    """
    Validate that there are no duplicate key combinations.
    
    Args:
        df: DataFrame to validate
        key_columns: List of column names forming the key
        table_name: Name of table for error messages
    
    Raises:
        ValueError: If duplicates are found
    """
    dup_count = (
        df.groupBy(*key_columns)
        .count()
        .filter(col("count") > 1)
        .count()
    )
    
    if dup_count > 0:
        raise ValueError(
            f"{table_name}: Found {dup_count:,} duplicate key combinations"
        )
