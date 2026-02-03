"""
Sample data transformation functions
"""

import logging
from spark.sql import SparkSession,DataFrame
from pyspark.sql.functions import (
    col, upper, trim, year, month, dayofmonth, 
    when, isnan, isnull, regexp_replace, cast
)
from pyspark.sql.types import DoubleType, IntegerType, LongType
from typing import List, Optional, Dict, Any

logger = logging.getLogger(__name__)


def clean_text_columns(df: DataFrame, columns: List[str]) -> DataFrame:
    """
    Clean text columns by trimming whitespace and converting to uppercase.
    
    Args:
        df: Input DataFrame
        columns: List of column names to clean
    
    Returns:
        DataFrame with cleaned columns
    """
    for column in columns:
        if column in df.columns:
            df = df.withColumn(column, upper(trim(col(column))))
    
    logger.info(f"Cleaned {len(columns)} text columns")
    return df


def extract_date_features(df: DataFrame, date_column: str, new_column_prefix: str = "date") -> DataFrame:
    """
    Extract year, month, and day from a date column.
    
    Args:
        df: Input DataFrame
        date_column: Name of the date column
        new_column_prefix: Prefix for new extracted columns
    
    Returns:
        DataFrame with extracted date features
    """
    if date_column not in df.columns:
        logger.warning(f"Column {date_column} not found in DataFrame")
        return df
    
    df = df.withColumn(f"{new_column_prefix}_year", year(col(date_column)))
    df = df.withColumn(f"{new_column_prefix}_month", month(col(date_column)))
    df = df.withColumn(f"{new_column_prefix}_day", dayofmonth(col(date_column)))
    
    logger.info(f"Extracted date features from {date_column}")
    return df


def remove_duplicates(df: DataFrame, subset: Optional[List[str]] = None) -> DataFrame:
    """
    Remove duplicate rows from DataFrame.
    
    Args:
        df: Input DataFrame
        subset: List of column names to consider for duplicates (None = all columns)
    
    Returns:
        DataFrame with duplicates removed
    """
    original_count = df.count()
    
    if subset:
        df = df.dropDuplicates(subset=subset)
    else:
        df = df.dropDuplicates()
    
    new_count = df.count()
    removed_count = original_count - new_count
    
    logger.info(f"Removed {removed_count} duplicate rows from {original_count} total rows")
    return df


def filter_nulls(df: DataFrame, columns: Optional[List[str]] = None) -> DataFrame:
    """
    Remove rows with null values in specified columns.
    
    Args:
        df: Input DataFrame
        columns: List of column names to check for nulls (None = all columns)
    
    Returns:
        DataFrame with null rows removed
    """
    original_count = df.count()
    
    if columns:
        df = df.dropna(subset=columns)
    else:
        df = df.dropna()
    
    new_count = df.count()
    removed_count = original_count - new_count
    
    logger.info(f"Removed {removed_count} rows with null values")
    return df


def trim_whitespace(df: DataFrame, columns: Optional[List[str]] = None) -> DataFrame:
    """
    Trim leading and trailing whitespace from string columns.
    
    Args:
        df: Input DataFrame
        columns: List of column names to trim (None = all string columns)
    
    Returns:
        DataFrame with trimmed columns
    """
    if columns is None:
        # Auto-detect string columns
        columns = [field.name for field in df.schema.fields if field.dataType.typeName() == "string"]
    
    for column in columns:
        if column in df.columns:
            df = df.withColumn(column, trim(col(column)))
    
    logger.info(f"Trimmed whitespace from {len(columns)} columns")
    return df


def replace_null_with_default(
    df: DataFrame,
    replacement_values: Dict[str, Any]
) -> DataFrame:
    """
    Replace null values with default/specified values.
    
    Args:
        df: Input DataFrame
        replacement_values: Dictionary mapping column names to replacement values
                           e.g., {"age": 0, "name": "Unknown", "salary": 0.0}
    
    Returns:
        DataFrame with nulls replaced
    """
    for column, default_value in replacement_values.items():
        if column in df.columns:
            df = df.withColumn(column, when(col(column).isNull(), default_value).otherwise(col(column)))
    
    logger.info(f"Replaced null values for {len(replacement_values)} columns with defaults")
    return df


def replace_values(
    df: DataFrame,
    replacements: Dict[str, Dict[Any, Any]]
) -> DataFrame:
    """
    Replace specific values in columns.
    
    Args:
        df: Input DataFrame
        replacements: Dictionary mapping column names to value replacement dicts
                     e.g., {"status": {"active": "A", "inactive": "I"}}
    
    Returns:
        DataFrame with replaced values
    """
    for column, value_map in replacements.items():
        if column in df.columns:
            replace_expr = col(column)
            for old_val, new_val in value_map.items():
                replace_expr = when(col(column) == old_val, new_val).otherwise(replace_expr)
            df = df.withColumn(column, replace_expr)
    
    logger.info(f"Replaced values in {len(replacements)} columns")
    return df


def validate_numeric_columns(
    df: DataFrame,
    numeric_columns: List[str],
    remove_invalid: bool = False
) -> DataFrame:
    """
    Validate numeric columns for valid numeric values.
    
    Args:
        df: Input DataFrame
        numeric_columns: List of column names that should be numeric
        remove_invalid: If True, remove rows with invalid numeric values; if False, flag them
    
    Returns:
        DataFrame with validated numeric columns
    """
    original_count = df.count()
    invalid_count = 0
    
    for column in numeric_columns:
        if column not in df.columns:
            logger.warning(f"Column '{column}' not found in DataFrame")
            continue
        
        # Count invalid rows (NaN or non-numeric when cast)
        invalid_rows = df.filter(
            (isnull(col(column))) | 
            (isnan(col(column).cast(DoubleType()))) |
            (col(column).cast(DoubleType()).isNull() & (col(column).isNotNull()))
        ).count()
        
        if remove_invalid:
            df = df.filter(~isnull(col(column)) & ~isnan(col(column).cast(DoubleType())))
            invalid_count += invalid_rows
    
    if remove_invalid:
        new_count = df.count()
        logger.info(f"Removed {new_count - original_count} rows with invalid numeric values")
    else:
        logger.info(f"Validated {len(numeric_columns)} numeric columns ({invalid_count} invalid values found)")
    
    return df


def standardize_text(
    df: DataFrame,
    columns: List[str],
    operations: Optional[List[str]] = None
) -> DataFrame:
    """
    Standardize text in columns (uppercase, lowercase, title case, remove special chars).
    
    Args:
        df: Input DataFrame
        columns: List of column names to standardize
        operations: List of operations to apply: "upper", "lower", "title", "remove_special"
                   Default: ["trim", "upper"]
    
    Returns:
        DataFrame with standardized text
    """
    if operations is None:
        operations = ["trim", "upper"]
    
    for column in columns:
        if column not in df.columns:
            logger.warning(f"Column '{column}' not found in DataFrame")
            continue
        
        expr = col(column)
        
        for operation in operations:
            if operation == "trim":
                expr = trim(expr)
            elif operation == "upper":
                from pyspark.sql.functions import upper as sql_upper
                expr = sql_upper(expr)
            elif operation == "lower":
                from pyspark.sql.functions import lower as sql_lower
                expr = sql_lower(expr)
            elif operation == "title":
                from pyspark.sql.functions import initcap
                expr = initcap(expr)
            elif operation == "remove_special":
                # Remove special characters (keep only alphanumeric and spaces)
                expr = regexp_replace(expr, "[^a-zA-Z0-9\\s]", "")
        
        df = df.withColumn(column, expr)
    
    logger.info(f"Standardized text in {len(columns)} columns with operations: {operations}")
    return df


def cast_data_types(
    df: DataFrame,
    type_mapping: Dict[str, str]
) -> DataFrame:
    """
    Cast columns to specified data types.
    
    Args:
        df: Input DataFrame
        type_mapping: Dictionary mapping column names to Spark SQL data types
                     e.g., {"age": "int", "salary": "double", "hire_date": "date"}
    
    Returns:
        DataFrame with casted columns
    """
    for column, target_type in type_mapping.items():
        if column in df.columns:
            try:
                df = df.withColumn(column, col(column).cast(target_type))
            except Exception as e:
                logger.warning(f"Failed to cast column '{column}' to {target_type}: {str(e)}")
    
    logger.info(f"Casted {len(type_mapping)} columns to specified types")
    return df


def remove_duplicate_rows(df: DataFrame, subset: Optional[List[str]] = None) -> DataFrame:
    """
    Remove completely duplicate rows.
    
    Args:
        df: Input DataFrame
        subset: List of column names to consider for duplicates (None = all columns)
    
    Returns:
        DataFrame with duplicates removed
    """
    original_count = df.count()
    
    if subset:
        df = df.dropDuplicates(subset=subset)
    else:
        df = df.dropDuplicates()
    
    new_count = df.count()
    removed_count = original_count - new_count
    
    logger.info(f"Removed {removed_count} duplicate rows from {original_count} total rows")
    return df
