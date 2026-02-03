"""
Unit tests for transformation functions
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DateType, IntegerType
from generic_utilities.trasformer_utilities import clean_text_columns, filter_nulls ,trim_whitespace, replace_null_with_default, extract_date_features, remove_duplicate_rows, replace_values, validate_numeric_columns, standardize_text, cast_data_types

from datetime import date
import sys
from pathlib import Path

# Add src directory to path
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from transformations.sample_transform import (
    clean_text_columns,
    remove_duplicates,
    extract_date_features,
    filter_nulls
)


@pytest.fixture(scope="session")
def spark():
    """Create Spark session for testing."""
    spark = SparkSession.builder \
        .master("local[1]") \
        .appName("test-etl") \
        .getOrCreate()
    yield spark
    spark.stop()


@pytest.fixture
def sample_dataframe(spark):
    """Create a sample DataFrame for testing."""
    data = [
        ("  John  ", "  Smith  "),
        ("  Jane  ", "  Doe  "),
        ("  John  ", "  Smith  "),  # Duplicate
    ]
    schema = StructType([
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True)
    ])
    return spark.createDataFrame(data, schema=schema)


@pytest.fixture
def date_dataframe(spark):
    """Create a sample DataFrame with date column."""
    data = [
        (date(2023, 1, 15),),
        (date(2023, 6, 20),),
        (date(2024, 12, 25),),
    ]
    schema = StructType([
        StructField("date_col", DateType(), True)
    ])
    return spark.createDataFrame(data, schema=schema)


def test_clean_text_columns(sample_dataframe):
    """Test text cleaning function."""
    result = clean_text_columns(sample_dataframe, ["first_name", "last_name"])
    
    # Verify cleaning
    rows = result.collect()
    assert rows[0]["first_name"] == "JOHN"
    assert rows[0]["last_name"] == "SMITH"


def test_remove_duplicates(sample_dataframe):
    """Test duplicate removal function."""
    original_count = sample_dataframe.count()
    result = remove_duplicates(sample_dataframe)
    
    assert result.count() == 2  # One duplicate removed


def test_extract_date_features(date_dataframe):
    """Test date feature extraction function."""
    result = extract_date_features(date_dataframe, "date_col", "extracted")
    
    # Verify date features were created
    assert "extracted_year" in result.columns
    assert "extracted_month" in result.columns
    assert "extracted_day" in result.columns
    
    rows = result.collect()
    assert rows[0]["extracted_year"] == 2023
    assert rows[0]["extracted_month"] == 1
    assert rows[0]["extracted_day"] == 15


def test_filter_nulls(spark):
    """Test null filtering function."""
    data = [
        ("John", "Smith"),
        ("Jane", None),
        ("Bob", "Johnson"),
    ]
    schema = StructType([
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True)
    ])
    df = spark.createDataFrame(data, schema=schema)
    
    result = filter_nulls(df, ["last_name"])
    assert result.count() == 2  # One row with null removed


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
