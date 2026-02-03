"""
Configurable ETL pipeline execution script

Supports multiple data sources (CSV, JSON, XML, JDBC), transformations, and output formats.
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


def get_loader_module(loader_type: str):
    """
    Dynamically import and return the appropriate loader module.
    
    Args:
        loader_type: Type of loader (csv, json, xml, postgresql, mysql, mssql, oracle, jdbc)
    
    Returns:
        Loader module
    """
    loader_mapping = {
        "csv": "loaders.csv_loader",
        "json": "loaders.json_loader",
        "jsonl": "loaders.json_loader",
        "xml": "loaders.xml_loader",
        "postgresql": "loaders.jdbc_loader",
        "postgres": "loaders.jdbc_loader",
        "mysql": "loaders.jdbc_loader",
        "mssql": "loaders.jdbc_loader",
        "oracle": "loaders.jdbc_loader",
        "jdbc": "loaders.jdbc_loader",
    }
    
    loader_type_lower = loader_type.lower()
    
    if loader_type_lower not in loader_mapping:
        raise ValueError(
            f"Unknown loader type: {loader_type}. "
            f"Supported: {list(set(loader_mapping.keys()))}"
        )
    
    module_name = loader_mapping[loader_type_lower]
    try:
        module = importlib.import_module(module_name)
        logger.info(f"Loaded {loader_type} loader module: {module_name}")
        return module
    except ImportError as e:
        logger.error(f"Error importing loader module {module_name}: {str(e)}")
        raise


def get_transformation_module(transformation_type: str):
    """
    Dynamically import transformation functions from sample_transform module.
    
    Args:
        transformation_type: Type of transformation
    
    Returns:
        Transformation module
    """
    try:
        module = importlib.import_module("transformations.sample_transform")
        logger.debug(f"Loaded transformation module for {transformation_type}")
        return module
    except ImportError as e:
        logger.error(f"Error importing transformation module: {str(e)}")
        raise


def get_writer_module(writer_type: str):
    """
    Dynamically import and return the appropriate writer module.
    
    Args:
        writer_type: Type of writer (parquet, csv)
    
    Returns:
        Writer module
    """
    writer_mapping = {
        "parquet": "writers.parquet_writer",
        "csv": "writers.parquet_writer",
    }
    
    writer_type_lower = writer_type.lower()
    
    if writer_type_lower not in writer_mapping:
        raise ValueError(
            f"Unknown writer type: {writer_type}. "
            f"Supported: {list(writer_mapping.keys())}"
        )
    
    module_name = writer_mapping[writer_type_lower]
    try:
        module = importlib.import_module(module_name)
        logger.info(f"Loaded {writer_type} writer module: {module_name}")
        return module
    except ImportError as e:
        logger.error(f"Error importing writer module {module_name}: {str(e)}")
        raise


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
        loader_module = get_loader_module(loader_type)
        path = input_config.get("path")
        options = input_config.get("options", {})
        
        # CSV Loader
        if loader_type == "csv":
            df = loader_module.load_csv(
                spark, path,
                header=options.get("header", True),
                inferSchema=options.get("inferSchema", True),
                **{k: v for k, v in options.items() if k not in ["header", "inferSchema"]}
            )
        
        # JSON Loader
        elif loader_type == "json":
            multiline = options.get("multiline", False)
            df = loader_module.load_json(spark, path, multiline=multiline)
        
        # JSONL Loader
        elif loader_type == "jsonl":
            df = loader_module.load_json_lines(spark, path)
        
        # XML Loader
        elif loader_type == "xml":
            row_tag = options.get("row_tag", "row")
            root_tag = options.get("root_tag")
            
            if root_tag:
                df = loader_module.load_xml_with_schema(
                    spark, path, row_tag=row_tag, root_tag=root_tag
                )
            else:
                df = loader_module.load_xml(spark, path, row_tag=row_tag)
        
        # Database Loaders
        elif loader_type == "postgresql":
            db_config = input_config.get("database", {})
            df = loader_module.load_postgresql(
                spark,
                host=db_config.get("host"),
                port=db_config.get("port", 5432),
                database=db_config.get("database"),
                user=db_config.get("user"),
                password=db_config.get("password"),
                table_or_query=input_config.get("table"),
                is_query=input_config.get("is_query", False)
            )
        
        elif loader_type in ["postgres"]:
            db_config = input_config.get("database", {})
            df = loader_module.load_postgresql(
                spark,
                host=db_config.get("host"),
                port=db_config.get("port", 5432),
                database=db_config.get("database"),
                user=db_config.get("user"),
                password=db_config.get("password"),
                table_or_query=input_config.get("table"),
                is_query=input_config.get("is_query", False)
            )
        
        elif loader_type == "mysql":
            db_config = input_config.get("database", {})
            df = loader_module.load_mysql(
                spark,
                host=db_config.get("host"),
                port=db_config.get("port", 3306),
                database=db_config.get("database"),
                user=db_config.get("user"),
                password=db_config.get("password"),
                table_or_query=input_config.get("table"),
                is_query=input_config.get("is_query", False)
            )
        
        elif loader_type == "mssql":
            db_config = input_config.get("database", {})
            df = loader_module.load_mssql(
                spark,
                host=db_config.get("host"),
                port=db_config.get("port", 1433),
                database=db_config.get("database"),
                user=db_config.get("user"),
                password=db_config.get("password"),
                table_or_query=input_config.get("table"),
                is_query=input_config.get("is_query", False)
            )
        
        elif loader_type == "oracle":
            db_config = input_config.get("database", {})
            df = loader_module.load_oracle(
                spark,
                host=db_config.get("host"),
                port=db_config.get("port", 1521),
                service_name=db_config.get("service_name"),
                user=db_config.get("user"),
                password=db_config.get("password"),
                table_or_query=input_config.get("table"),
                is_query=input_config.get("is_query", False)
            )
        
        elif loader_type == "jdbc":
            from loaders.jdbc_loader import JDBCLoader
            jdbc_config = input_config.get("jdbc", {})
            loader_obj = JDBCLoader(
                spark,
                jdbc_url=jdbc_config.get("url"),
                user=jdbc_config.get("user"),
                password=jdbc_config.get("password"),
                driver=jdbc_config.get("driver")
            )
            df = loader_obj.load_table(input_config.get("table"))
        
        else:
            raise ValueError(f"Unsupported loader type: {loader_type}")
        
        logger.info(f"Data loaded successfully: {df.count()} rows")
        return df
    
    except Exception as e:
        logger.error(f"Error loading data: {str(e)}")
        raise


def apply_transformations(df: DataFrame, transformations_config: Optional[list]) -> DataFrame:
    """
    Apply transformations based on configuration using the transformations module.
    
    Args:
        df: Input DataFrame
        transformations_config: List of transformation configurations
    
    Returns:
        Transformed DataFrame
    """
    if not transformations_config:
        logger.info("No transformations configured")
        return df
    
    logger.info("Applying transformations...")
    transform_module = get_transformation_module("all")
    
    for transform in transformations_config:
        transform_type = transform.get("type", "").lower()
        enabled = transform.get("enabled", True)
        params = transform.get("params", {})
        
        if not enabled:
            logger.info(f"Skipping disabled transformation: {transform_type}")
            continue
        
        try:
            logger.info(f"Applying transformation: {transform_type}")
            
            # Map transformation type to function name
            function_map = {
                "clean_text": "clean_text_columns",
                "remove_duplicates": "remove_duplicate_rows",
                "extract_date_features": "extract_date_features",
                "filter_nulls": "filter_nulls",
                "trim_whitespace": "trim_whitespace",
                "replace_null_with_default": "replace_null_with_default",
                "replace_values": "replace_values",
                "validate_numeric": "validate_numeric_columns",
                "standardize_text": "standardize_text",
                "cast_data_types": "cast_data_types",
            }
            
            if transform_type not in function_map:
                logger.warning(f"Unknown transformation type: {transform_type}")
                continue
            
            # Get the transformation function from the module
            function_name = function_map[transform_type]
            transform_func = getattr(transform_module, function_name, None)
            
            if not transform_func:
                logger.warning(f"Transformation function {function_name} not found in module")
                continue
            
            # Apply transformation based on type
            if transform_type == "clean_text":
                columns = params.get("columns", [])
                df = transform_func(df, columns)
            
            elif transform_type == "remove_duplicates":
                subset = params.get("subset")
                df = transform_func(df, subset=subset)
            
            elif transform_type == "extract_date_features":
                date_column = params.get("date_column") or params.get("column")
                prefix = params.get("prefix", "date")
                df = transform_func(df, date_column, new_column_prefix=prefix)
            
            elif transform_type == "filter_nulls":
                columns = params.get("columns")
                df = transform_func(df, columns=columns)
            
            elif transform_type == "trim_whitespace":
                columns = params.get("columns")
                df = transform_func(df, columns=columns)
            
            elif transform_type == "replace_null_with_default":
                replacement_values = params.get("values", {})
                df = transform_func(df, replacement_values)
            
            elif transform_type == "replace_values":
                replacements = params.get("replacements", {})
                df = transform_func(df, replacements)
            
            elif transform_type == "validate_numeric":
                numeric_columns = params.get("columns", [])
                remove_invalid = params.get("remove_invalid", False)
                df = transform_func(df, numeric_columns, remove_invalid=remove_invalid)
            
            elif transform_type == "standardize_text":
                columns = params.get("columns", [])
                operations = params.get("operations", ["trim", "upper"])
                df = transform_func(df, columns, operations=operations)
            
            elif transform_type == "cast_data_types":
                type_mapping = params.get("types", {})
                df = transform_func(df, type_mapping)
        
        except Exception as e:
            logger.error(f"Error applying {transform_type} transformation: {str(e)}")
            raise
    
    logger.info(f"Transformations completed. Final row count: {df.count()}")
    return df


def write_to_layer(df: DataFrame, layer_config: Dict[str, Any], layer_name: str) -> None:
    """
    Write data to a specific layer (bronze, silver, gold, etc.) with layer-specific transformations.
    
    Args:
        df: DataFrame to write
        layer_config: Configuration for the layer
        layer_name: Name of the layer (bronze, silver, gold)
    """
    layer_path = layer_config.get("path")
    layer_transformations = layer_config.get("transformations", [])
    write_config = layer_config.get("write", {})
    
    logger.info(f"Processing {layer_name.upper()} layer...")
    
    # Apply layer-specific transformations
    if layer_transformations:
        logger.info(f"Applying {len(layer_transformations)} transformations for {layer_name} layer")
        df = apply_transformations(df, layer_transformations)
    
    # Write layer data
    writer_type = write_config.get("type", "parquet").lower()
    mode = write_config.get("mode", "overwrite")
    options = write_config.get("options", {})
    
    logger.info(f"Writing {layer_name} layer to {layer_path}")
    
    try:
        writer_module = get_writer_module(writer_type)
        
        if writer_type == "parquet":
            partition_by = options.get("partition_by")
            compression = options.get("compression", "snappy")
            writer_module.write_parquet(
                df, layer_path, mode=mode,
                partition_by=partition_by, compression=compression
            )
        
        elif writer_type == "csv":
            header = options.get("header", True)
            delimiter = options.get("delimiter", ",")
            writer_module.write_csv(
                df, layer_path, mode=mode,
                header=header, delimiter=delimiter
            )
        
        else:
            raise ValueError(f"Unsupported writer type: {writer_type}")
        
        logger.info(f"{layer_name.upper()} layer written successfully to {layer_path}")
    
    except Exception as e:
        logger.error(f"Error writing {layer_name} layer: {str(e)}")
        raise


def write_data(df: DataFrame, output_config: Dict[str, Any]) -> None:
    """
    Write data using the appropriate writer module based on configuration.
    Supports both single output and multi-layer (bronze/silver/gold) architecture.
    
    Args:
        df: DataFrame to write
        output_config: Configuration dictionary with writer settings
    """
    # Check if using multi-layer architecture
    if "layers" in output_config and output_config.get("layers"):
        logger.info("Writing to multi-layer architecture (bronze/silver/gold)...")
        layers = output_config.get("layers", {})
        
        for layer_name, layer_config in layers.items():
            if layer_config.get("enabled", True):
                write_to_layer(df, layer_config, layer_name)
            else:
                logger.info(f"Skipping disabled layer: {layer_name}")
    
    # Single output mode (backward compatibility)
    else:
        writer_type = output_config.get("type", "parquet").lower()
        path = output_config.get("path")
        mode = output_config.get("mode", "overwrite")
        
        logger.info(f"Writing data using '{writer_type}' writer to {path}...")
        
        try:
            writer_module = get_writer_module(writer_type)
            options = output_config.get("options", {})
            
            if writer_type == "parquet":
                partition_by = options.get("partition_by")
                compression = options.get("compression", "snappy")
                writer_module.write_parquet(
                    df, path, mode=mode,
                    partition_by=partition_by, compression=compression
                )
            
            elif writer_type == "csv":
                header = options.get("header", True)
                delimiter = options.get("delimiter", ",")
                writer_module.write_csv(
                    df, path, mode=mode,
                    header=header, delimiter=delimiter
                )
            
            else:
                raise ValueError(f"Unsupported writer type: {writer_type}")
            
            logger.info(f"Data written successfully to {path}")
        
        except Exception as e:
            logger.error(f"Error writing data: {str(e)}")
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
  python main.py --loader json --writer csv
  python main.py --input-path data/input/ --output-path data/output/
  python main.py --dry-run
        """
    )
    parser.add_argument(
        "--config",
        type=str,
        default="config/config.yaml",
        help="Path to configuration YAML file"
    )
    parser.add_argument(
        "--loader",
        type=str,
        help="Override loader type (csv, json, xml, postgresql, mysql, etc.)"
    )
    parser.add_argument(
        "--input-path",
        type=str,
        help="Override input path"
    )
    parser.add_argument(
        "--output-path",
        type=str,
        help="Override output path"
    )
    parser.add_argument(
        "--writer",
        type=str,
        help="Override writer type (parquet, csv)"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run without writing output"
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
        
        # Override configuration with command-line arguments
        if args.loader:
            config["input"]["type"] = args.loader
        if args.input_path:
            config["input"]["path"] = args.input_path
        if args.output_path:
            config["output"]["path"] = args.output_path
        if args.writer:
            config["output"]["type"] = args.writer
        
        # Initialize Spark session
        spark_config = config.get("spark", {})
        spark = get_spark_session(
            app_name=spark_config.get("app_name", "PySpark ETL Pipeline"),
            master=spark_config.get("master", "local[*]"),
            memory=spark_config.get("memory", "4g")
        )
        
        # Load data
        input_config = config.get("input", {})
        df = load_data(spark, input_config)
        logger.info(f"Initial row count: {df.count()}")
        logger.info(f"Columns: {df.columns}")
        
        # Apply transformations
        transformations_config = config.get("transformations", [])
        df = apply_transformations(df, transformations_config)
        
        # Write output
        if not args.dry_run:
            output_config = config.get("output", {})
            write_data(df, output_config)
        else:
            logger.info("Dry-run mode: skipping output write")
        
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
