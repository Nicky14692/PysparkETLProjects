"""
XML file loading utilities
"""

import logging
from pathlib import Path
from pyspark.sql import SparkSession, DataFrame
from typing import Optional

logger = logging.getLogger(__name__)


def load_xml(
    spark: SparkSession,
    path: str,
    row_tag: str = "row",
    **options
) -> DataFrame:
    """
    Load XML file into a Spark DataFrame.
    
    Note: Requires 'spark-xml' package. Install with:
    pip install spark-xml
    
    Args:
        spark: SparkSession object
        path: Path to XML file or directory
        row_tag: The XML tag that represents each row
        **options: Additional read options (charset, encoding, etc.)
    
    Returns:
        Spark DataFrame
    """
    try:
        df = spark.read.format("xml").option("rowTag", row_tag)
        
        # Add any additional options
        for key, value in options.items():
            df = df.option(key, value)
        
        df = df.load(path)
        
        logger.info(f"Successfully loaded XML from {path}: {df.count()} rows")
        return df
    
    except Exception as e:
        logger.error(f"Error loading XML from {path}: {str(e)}")
        raise


def load_xml_with_schema(
    spark: SparkSession,
    path: str,
    row_tag: str = "row",
    root_tag: str = "root",
    **options
) -> DataFrame:
    """
    Load XML file with explicit root and row tags.
    
    Args:
        spark: SparkSession object
        path: Path to XML file or directory
        row_tag: The XML tag that represents each row
        root_tag: The root XML tag
        **options: Additional read options
    
    Returns:
        Spark DataFrame
    """
    try:
        df = spark.read.format("xml").option("rowTag", row_tag).option("rootTag", root_tag)
        
        # Add any additional options
        for key, value in options.items():
            df = df.option(key, value)
        
        df = df.load(path)
        
        logger.info(f"Successfully loaded XML from {path} with tags root='{root_tag}', row='{row_tag}': {df.count()} rows")
        return df
    
    except Exception as e:
        logger.error(f"Error loading XML from {path}: {str(e)}")
        raise


def load_multiple_xml(
    spark: SparkSession,
    paths: list,
    row_tag: str = "row",
    **options
) -> DataFrame:
    """
    Load multiple XML files and combine them.
    
    Args:
        spark: SparkSession object
        paths: List of paths to XML files
        row_tag: The XML tag that represents each row
        **options: Additional read options
    
    Returns:
        Combined Spark DataFrame
    """
    dfs = []
    
    for path in paths:
        try:
            df = load_xml(spark, path, row_tag=row_tag, **options)
            dfs.append(df)
        except Exception as e:
            logger.warning(f"Skipping file {path}: {str(e)}")
    
    if not dfs:
        raise ValueError("No XML files were successfully loaded")
    
    # Union all DataFrames
    combined_df = dfs[0]
    for df in dfs[1:]:
        combined_df = combined_df.unionByName(df)
    
    logger.info(f"Combined {len(dfs)} XML files: {combined_df.count()} total rows")
    return combined_df
