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
from generic_utilities.transformer_utilities import (
    clean_text_columns,
    filter_nulls,
    trim_whitespace,
    replace_null_with_default,
    extract_date_features,
    remove_duplicate_rows,
    replace_values,
    validate_numeric_columns,
    standardize_text,
    cast_data_types,
)
from generic_utilities.writers import write_parquet


logger = logging.getLogger(__name__)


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
            
            if not function_name:
                logger.warning(f"Transformation function {function_name} not found in module")
                continue
            
            # Apply transformation based on type
            if transform_type == "clean_text":
                columns = params.get("columns", [])
                df = clean_text_columns(df, columns)
            
            elif transform_type == "remove_duplicates":
                subset = params.get("subset")
                df = remove_duplicate_rows(df, subset=subset)
            
            elif transform_type == "extract_date_features":
                date_column = params.get("date_column") or params.get("column")
                prefix = params.get("prefix", "date")
                df = extract_date_features(df, date_column, new_column_prefix=prefix)
            
            elif transform_type == "filter_nulls":
                columns = params.get("columns")
                df = filter_nulls(df, columns=columns)
            
            elif transform_type == "trim_whitespace":
                columns = params.get("columns")
                df = trim_whitespace(df, columns=columns)
            
            elif transform_type == "replace_null_with_default":
                replacement_values = params.get("values", {})
                df = replace_null_with_default(df, replacement_values)
            
            elif transform_type == "replace_values":
                replacements = params.get("replacements", {})
                df = replace_values(df, replacements)
            
            elif transform_type == "validate_numeric":
                numeric_columns = params.get("columns", [])
                remove_invalid = params.get("remove_invalid", False)
                df = validate_numeric_columns(df, numeric_columns, remove_invalid=remove_invalid)
            
            elif transform_type == "standardize_text":
                columns = params.get("columns", [])
                operations = params.get("operations", ["trim", "upper"])
                df = standardize_text(df, columns, operations=operations)
            
            elif transform_type == "cast_data_types":
                type_mapping = params.get("types", {})
                df = cast_data_types(df, type_mapping)
        
        except Exception as e:
            logger.error(f"Error applying {transform_type} transformation: {str(e)}")
            raise
    
    logger.info(f"Transformations completed. Final row count: {df.count()}")
    return df


def load_bronze_silver_layer(spark:SparkSession,config: Dict[str, Any]) -> DataFrame:
    try :
    
                 
            transformations_config = config.get("transformations", [])           

            table_name = config.get("table_name","employee_data")
            output_path = config.get("path")+"/silver/"+table_name
            write_config = config.get("write", {})
            mode=  write_config.get("mode","overwrite")
            partition_by= write_config.get("partition_by",None)
            
            df = spark.table("bronze_"+table_name)
            transformations_config = config.get("transformations", [])
            # Apply transformations
            df = apply_transformations(df, transformations_config)

            write_parquet (df ,
                    output_path,
                    mode,
                    partition_by
                ).saveAsTable("silver_"+table_name)
           
            logger.info(f"Wrote silver table silver_{table_name} to {output_path}")
            return df
           


    except Exception as e:
        logger.error(f"Error loading data: {str(e)}")
        raise