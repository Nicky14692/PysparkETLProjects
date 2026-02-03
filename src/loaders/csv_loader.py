"""
CSV file loading utilities
"""

import logging
from pathlib import Path
from pyspark.sql import SparkSession, DataFrame
from typing import Dict, Optional

logger = logging.getLogger(__name__)


def load_csv(
    spark: SparkSession,
    path: str,
    header: bool = True,
    infer_schema: bool = True,
    **options
) -> DataFrame:
    """
    Load CSV file into a Spark DataFrame.
    
    Args:
        spark: SparkSession object
        path: Path to CSV file or directory
        header: Whether CSV has header row
        infer_schema: Whether to infer schema from data
        **options: Additional read options (delimiter, encoding, etc.)
    
    Returns:
        Spark DataFrame
    """
    try:
        df = spark.read.option("header", header).option("inferSchema", infer_schema)
        
        # Add any additional options
        for key, value in options.items():
            df = df.option(key, value)
        
        df = df.csv(path)
        
        logger.info(f"Successfully loaded CSV from {path}: {df.count()} rows")
        return df
    
    except Exception as e:
        logger.error(f"Error loading CSV from {path}: {str(e)}")
        raise


def load_multiple_csv(
    spark: SparkSession,
    paths: list,
    **options
) -> DataFrame:
    """
    Load multiple CSV files and combine them.
    
    Args:
        spark: SparkSession object
        paths: List of paths to CSV files
        **options: Additional read options
    
    Returns:
        Combined Spark DataFrame
    """
    dfs = []
    
    for path in paths:
        try:
            df = load_csv(spark, path, **options)
            dfs.append(df)
        except Exception as e:
            logger.warning(f"Skipping file {path}: {str(e)}")
    
    if not dfs:
        raise ValueError("No CSV files were successfully loaded")
    
    # Union all DataFrames
    combined_df = dfs[0]
    for df in dfs[1:]:
        combined_df = combined_df.unionByName(df)
    
    logger.info(f"Combined {len(dfs)} CSV files: {combined_df.count()} total rows")
    return combined_df
