"""
Utility functions for Spark session management
"""

import logging
from pyspark.sql import SparkSession
from typing import Optional

logger = logging.getLogger(__name__)


def get_spark_session(
    app_name: str = "PySpark ETL Pipeline",
    master: str = "local[*]",
    memory: str = "4g",
    **kwargs
) -> SparkSession:
    """
    Create or retrieve a Spark session.
    
    Args:
        app_name: Name of the Spark application
        master: Master URL (local[*], yarn, mesos, etc.)
        memory: Driver memory allocation
        **kwargs: Additional Spark configuration options
    
    Returns:
        SparkSession object
    """
    builder = SparkSession.builder.appName(app_name).master(master)
    
    # Set driver memory
    builder.config("spark.driver.memory", memory)
    
    # Add any additional configurations
    for key, value in kwargs.items():
        builder.config(key, value)
    
    spark = builder.getOrCreate().enableHiveSupport()
    logger.info(f"Spark session created: {app_name} on {master}")
    
    return spark


def stop_spark_session(spark: SparkSession) -> None:
    """
    Gracefully stop a Spark session.
    
    Args:
        spark: SparkSession object to stop
    """
    if spark:
        spark.stop()
        logger.info("Spark session stopped")
