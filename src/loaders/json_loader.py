"""
JSON file loading utilities
"""

import logging
from pathlib import Path
from pyspark.sql import SparkSession, DataFrame
from typing import Dict, Optional

logger = logging.getLogger(__name__)


def load_json(
    spark: SparkSession,
    path: str,
    multiline: bool = False,
    **options
) -> DataFrame:
    """
    Load JSON file into a Spark DataFrame.
    
    Args:
        spark: SparkSession object
        path: Path to JSON file or directory
        multiline: Whether JSON is on multiple lines (true for pretty-printed JSON)
        **options: Additional read options (encoding, charset, etc.)
    
    Returns:
        Spark DataFrame
    """
    try:
        df = spark.read.option("multiline", multiline)
        
        # Add any additional options
        for key, value in options.items():
            df = df.option(key, value)
        
        df = df.json(path)
        
        logger.info(f"Successfully loaded JSON from {path}: {df.count()} rows")
        return df
    
    except Exception as e:
        logger.error(f"Error loading JSON from {path}: {str(e)}")
        raise


def load_json_lines(
    spark: SparkSession,
    path: str,
    **options
) -> DataFrame:
    """
    Load JSON Lines (JSONL) file - one JSON object per line.
    
    Args:
        spark: SparkSession object
        path: Path to JSONL file or directory
        **options: Additional read options
    
    Returns:
        Spark DataFrame
    """
    try:
        df = spark.read.option("multiline", False)
        
        # Add any additional options
        for key, value in options.items():
            df = df.option(key, value)
        
        df = df.json(path)
        
        logger.info(f"Successfully loaded JSONL from {path}: {df.count()} rows")
        return df
    
    except Exception as e:
        logger.error(f"Error loading JSONL from {path}: {str(e)}")
        raise


def load_multiple_json(
    spark: SparkSession,
    paths: list,
    multiline: bool = False,
    **options
) -> DataFrame:
    """
    Load multiple JSON files and combine them.
    
    Args:
        spark: SparkSession object
        paths: List of paths to JSON files
        multiline: Whether JSON is on multiple lines
        **options: Additional read options
    
    Returns:
        Combined Spark DataFrame
    """
    dfs = spark.emptyDataFrame
    
    for path in paths:
        try:
            df = load_json(spark, path, multiline=multiline, **options)
            dfs.append(df)
        except Exception as e:
            logger.warning(f"Skipping file {path}: {str(e)}")
    
    if not dfs:
        raise ValueError("No JSON files were successfully loaded")
    
    # Union all DataFrames
    combined_df = dfs[0]
    for df in dfs[1:]:
        combined_df = combined_df.unionByName(df)
    
    logger.info(f"Combined {len(dfs)} JSON files: {combined_df.count()} total rows")
    return combined_df
