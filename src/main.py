"""
Configurable ETL pipeline execution script

Supports multiple data sources (CSV, JSON, etc), transformations, and output formats.
Uses modular loaders, transformations, and writers based on configuration.
"""

import logging
import yaml
import argparse
import sys
import importlib
from pathlib import Path
from typing import Any, Callable, Optional, Dict
from config.logging_config import setup_logging
from spark_utils import get_spark_session, stop_spark_session
from pyspark.sql import DataFrame, SparkSession
from transformations.bnz_ingestion import load_bronze_layer
from transformations.bnz_silver_transformer import load_bronze_silver_layer

# Setup logging
logger = setup_logging(log_level="INFO")


def load_config(config_path: str = "config/config.yaml") -> dict:
    """Load configuration from YAML file."""
    try:
        with open(config_path, "r") as f:
            config = yaml.safe_load(f)
        logger.info(f"Configuration loaded from {config_path}")
        return config
    except Exception as e:
        logger.error(f"Error loading configuration: {str(e)}")
        raise


def parse_arguments():
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Configurable PySpark ETL Pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python main.py
  python main.py --config custom.yaml
  python main.py --layer bronze
  
        """
    )
    parser.add_argument(
        "--config",
        type=str,
        default="config/config.yaml",
        help="Path to configuration YAML file"
    )
    
    parser.add_argument(
        "--layer",
        type=str,
        help="Specify which layer to process (bronze, silver, gold)"
    )
    
    return parser.parse_args()


def main():
    """
    Main ETL pipeline execution with modular loaders, transformations, and writers.
    """
    spark = None
    args = parse_arguments()
    
    try:
        # Load configuration
        config = load_config(args.config)
        layer= args.layer
                
        # Initialize Spark session
        spark_config = config.get("spark", {})
        spark = get_spark_session(
            app_name=spark_config.get("app_name", "PySpark ETL Pipeline"),
            master=spark_config.get("master", "local[*]"),
            memory=spark_config.get("memory", "4g")
        )
        
   
        layers_config = config.get("layers", {})
        if "bronze" in layers_config and layers_config["bronze"].get("enabled", True) and layer=="bronze":
            config=layers_config.get("bronze",{})
            load_bronze_layer(spark,config)      
        elif "silver" in layers_config and layers_config["silver"].get("enabled", True) and layer=="silver":
            config=layers_config.get("silver",{})
            load_bronze_silver_layer(spark,config)
        elif "gold" in layers_config and layers_config["gold"].get("enabled", True) and layer=="gold":
            config=layers_config.get("gold",{})
            load_bronze_layer(spark,config)    

        
        logger.info("ETL pipeline completed successfully!")
    
    except Exception as e:
        logger.error(f"ETL pipeline failed: {str(e)}")
        raise
    
    finally:
        # Stop Spark session
        if spark:
            stop_spark_session(spark)


if __name__ == "__main__":
    main()
