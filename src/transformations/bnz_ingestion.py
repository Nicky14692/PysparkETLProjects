import logging
import yaml
import argparse
import sys
import importlib
from generic_utilities.csv_loader import load_csv
from generic_utilities.json_loader import load_json
from generic_utilities.writers import write_csv
from generic_utilities.writers import write_parquet


from pathlib import Path
from typing import Any, Dict, Optional
from config.logging_config import setup_logging
from spark_utils import get_spark_session, stop_spark_session
from pyspark.sql import DataFrame, SparkSession,functions as F

logger = logging.getLogger(__name__)

def load_data(spark: SparkSession, input_config: Dict[str, Any]) -> DataFrame:
    """
    Load data using the appropriate loader module based on configuration.
    
    Args:
        spark: SparkSession object
        input_config: Configuration dictionary with loader settings
    
    Returns:
        Spark DataFrame
    """
    loader_type = input_config.get("type", "csv").lower()
    logger.info(f"Loading data using '{loader_type}' loader...")
    
    try:
        # loader_module = get_loader_module(loader_type)
        path = input_config.get("path")
        options = input_config.get("options", {})
        
        # CSV Loader
        if loader_type == "csv":
            df = load_csv(
                spark, path,
                header=options.get("header", True),
                inferSchema=options.get("inferSchema", True),
                **{k: v for k, v in options.items() if k not in ["header", "inferSchema"]}
            )
        
        # JSON Loader
        elif loader_type == "json":
            multiline = options.get("multiline", False)
            df = load_json(spark, path, multiline=multiline)

        else:
            raise ValueError(f"Unsupported loader type: {loader_type}")
        
        logger.info(f"Data loaded successfully: {df.count()} rows")
        return df
    
    except Exception as e:
        logger.error(f"Error loading data: {str(e)}")
        raise




def load_bronze_layer(spark:SparkSession,config: Dict[str, Any]) -> DataFrame:
    try :
            
            df = load_data(spark, config)
            df = df.withColumn("ingestion_date",F.date_format(F.current_date(), "yyyyMMdd").cast("int"))
            table_name = config.get("table_name","employee_data")
            output_path = config.get("output_path",{})+"/"+table_name
            mode=  config.get("mode","overwrite")
            partition_by= config.get("partition_by",None)
            write_parquet (df ,
                    output_path,
                    mode,
                    partition_by
                ).saveAsTable("bronze_"+table_name)
           


    except Exception as e:
        logger.error(f"Error loading data: {str(e)}")
        raise   