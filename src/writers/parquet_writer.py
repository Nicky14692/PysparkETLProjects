"""
Parquet file writing utilities
"""

import logging
from pathlib import Path
from pyspark.sql import DataFrame
from typing import Optional

logger = logging.getLogger(__name__)


def write_parquet(
    df: DataFrame,
    path: str,
    mode: str = "overwrite",
    partition_by: Optional[list] = None,
    compression: str = "snappy"
) -> None:
    """
    Write Spark DataFrame to Parquet format.
    
    Args:
        df: Input DataFrame
        path: Output path for Parquet files
        mode: Write mode (overwrite, append, ignore, error)
        partition_by: List of columns to partition by
        compression: Compression codec (snappy, gzip, none)
    
    Returns:
        None
    """
    try:
        writer = df.write.mode(mode).option("compression", compression)
        
        if partition_by:
            writer = writer.partitionBy(partition_by)
        
        writer.parquet(path)
        
        logger.info(f"Successfully wrote {df.count()} rows to {path}")
    
    except Exception as e:
        logger.error(f"Error writing Parquet to {path}: {str(e)}")
        raise


def write_csv(
    df: DataFrame,
    path: str,
    mode: str = "overwrite",
    header: bool = True,
    delimiter: str = ","
) -> None:
    """
    Write Spark DataFrame to CSV format.
    
    Args:
        df: Input DataFrame
        path: Output path for CSV files
        mode: Write mode (overwrite, append, ignore, error)
        header: Whether to write header row
        delimiter: Field delimiter
    
    Returns:
        None
    """
    try:
        df.coalesce(1).write.mode(mode).option("header", header).option(
            "delimiter", delimiter
        ).csv(path)
        
        logger.info(f"Successfully wrote {df.count()} rows to {path}")
    
    except Exception as e:
        logger.error(f"Error writing CSV to {path}: {str(e)}")
        raise
