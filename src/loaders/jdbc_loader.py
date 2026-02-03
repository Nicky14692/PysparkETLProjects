"""
Generic JDBC-based RDBMS (Relational Database Management System) loader utilities

Supports any database with a JDBC driver: PostgreSQL, MySQL, Oracle, SQL Server, etc.

JDBC Driver Installation:
- PostgreSQL: pip install psycopg2-binary (or provide postgresql-42.x.jar)
- MySQL: pip install mysql-connector-python (or provide mysql-connector-java-8.x.jar)
- Oracle: Download ojdbc8.jar
- SQL Server: Download mssql-jdbc-12.x.jar

For production, download JAR files and pass via --jars parameter to spark-submit
"""

import logging
from pyspark.sql import SparkSession, DataFrame
from typing import Optional, Dict, List

logger = logging.getLogger(__name__)


class JDBCLoader:
    """Generic JDBC loader for relational databases."""
    
    def __init__(
        self,
        spark: SparkSession,
        jdbc_url: str,
        user: str,
        password: str,
        driver: str,
        properties: Optional[Dict[str, str]] = None
    ):
        """
        Initialize JDBC loader with connection parameters.
        
        Args:
            spark: SparkSession object
            jdbc_url: JDBC connection URL (e.g., jdbc:postgresql://localhost:5432/dbname)
            user: Database username
            password: Database password
            driver: JDBC driver class (e.g., org.postgresql.Driver)
            properties: Additional connection properties
        """
        self.spark = spark
        self.jdbc_url = jdbc_url
        self.user = user
        self.password = password
        self.driver = driver
        self.properties = properties or {}
        
        logger.info(f"JDBC Loader initialized for {jdbc_url}")
    
    def load_table(
        self,
        table_name: str,
        **read_options
    ) -> DataFrame:
        """
        Load a complete table from the database.
        
        Args:
            table_name: Name of the table to load
            **read_options: Additional Spark read options (numPartitions, fetchsize, etc.)
        
        Returns:
            Spark DataFrame
        """
        try:
            df = self.spark.read \
                .format("jdbc") \
                .option("url", self.jdbc_url) \
                .option("dbtable", table_name) \
                .option("user", self.user) \
                .option("password", self.password) \
                .option("driver", self.driver)
            
            # Add connection properties
            for key, value in self.properties.items():
                df = df.option(key, value)
            
            # Add any read options
            for key, value in read_options.items():
                df = df.option(key, value)
            
            result = df.load()
            
            logger.info(f"Successfully loaded table '{table_name}': {result.count()} rows")
            return result
        
        except Exception as e:
            logger.error(f"Error loading table '{table_name}': {str(e)}")
            raise
    
    def load_query(
        self,
        query: str,
        **read_options
    ) -> DataFrame:
        """
        Load data from a custom SQL query.
        
        Args:
            query: SQL SELECT query to execute
            **read_options: Additional Spark read options
        
        Returns:
            Spark DataFrame
        """
        try:
            # Wrap query in parentheses for Spark JDBC
            wrapped_query = f"({query}) AS query"
            
            df = self.spark.read \
                .format("jdbc") \
                .option("url", self.jdbc_url) \
                .option("dbtable", wrapped_query) \
                .option("user", self.user) \
                .option("password", self.password) \
                .option("driver", self.driver)
            
            # Add connection properties
            for key, value in self.properties.items():
                df = df.option(key, value)
            
            # Add any read options
            for key, value in read_options.items():
                df = df.option(key, value)
            
            result = df.load()
            
            logger.info(f"Successfully executed query: {result.count()} rows")
            return result
        
        except Exception as e:
            logger.error(f"Error executing query: {str(e)}")
            raise
    
    def load_multiple_tables(
        self,
        table_names: List[str],
        **read_options
    ) -> Dict[str, DataFrame]:
        """
        Load multiple tables and return as dictionary.
        
        Args:
            table_names: List of table names to load
            **read_options: Additional Spark read options
        
        Returns:
            Dictionary mapping table names to DataFrames
        """
        result_dfs = {}
        
        for table in table_names:
            try:
                df = self.load_table(table, **read_options)
                result_dfs[table] = df
            except Exception as e:
                logger.warning(f"Failed to load table '{table}': {str(e)}")
        
        if not result_dfs:
            raise ValueError("No tables were successfully loaded")
        
        logger.info(f"Successfully loaded {len(result_dfs)} out of {len(table_names)} tables")
        return result_dfs
    
    def load_with_partitioning(
        self,
        table_name: str,
        partition_column: str,
        num_partitions: int = 4,
        lower_bound: Optional[int] = None,
        upper_bound: Optional[int] = None,
        **read_options
    ) -> DataFrame:
        """
        Load table with partitioning for parallel reading.
        
        Args:
            table_name: Name of the table to load
            partition_column: Column to use for partitioning (should be numeric or date)
            num_partitions: Number of partitions to create
            lower_bound: Lower bound for partitioning (if None, auto-determined)
            upper_bound: Upper bound for partitioning (if None, auto-determined)
            **read_options: Additional Spark read options
        
        Returns:
            Spark DataFrame
        """
        try:
            df = self.spark.read \
                .format("jdbc") \
                .option("url", self.jdbc_url) \
                .option("dbtable", table_name) \
                .option("user", self.user) \
                .option("password", self.password) \
                .option("driver", self.driver) \
                .option("partitionColumn", partition_column) \
                .option("numPartitions", num_partitions)
            
            # Set bounds if provided
            if lower_bound is not None:
                df = df.option("lowerBound", lower_bound)
            if upper_bound is not None:
                df = df.option("upperBound", upper_bound)
            
            # Add connection properties
            for key, value in self.properties.items():
                df = df.option(key, value)
            
            # Add any read options
            for key, value in read_options.items():
                df = df.option(key, value)
            
            result = df.load()
            
            logger.info(f"Successfully loaded partitioned table '{table_name}': {result.count()} rows across {num_partitions} partitions")
            return result
        
        except Exception as e:
            logger.error(f"Error loading partitioned table '{table_name}': {str(e)}")
            raise


# Convenience functions for common databases

def load_postgresql(
    spark: SparkSession,
    host: str,
    port: int,
    database: str,
    user: str,
    password: str,
    table_or_query: str,
    is_query: bool = False,
    **options
) -> DataFrame:
    """
    Load data from PostgreSQL database.
    
    Args:
        spark: SparkSession object
        host: PostgreSQL host
        port: PostgreSQL port (default 5432)
        database: Database name
        user: Username
        password: Password
        table_or_query: Table name or SQL query
        is_query: Whether table_or_query is a SQL query
        **options: Additional options
    
    Returns:
        Spark DataFrame
    """
    jdbc_url = f"jdbc:postgresql://{host}:{port}/{database}"
    loader = JDBCLoader(
        spark,
        jdbc_url,
        user,
        password,
        "org.postgresql.Driver",
        options
    )
    
    if is_query:
        return loader.load_query(table_or_query)
    else:
        return loader.load_table(table_or_query)


def load_mysql(
    spark: SparkSession,
    host: str,
    port: int,
    database: str,
    user: str,
    password: str,
    table_or_query: str,
    is_query: bool = False,
    **options
) -> DataFrame:
    """
    Load data from MySQL database.
    
    Args:
        spark: SparkSession object
        host: MySQL host
        port: MySQL port (default 3306)
        database: Database name
        user: Username
        password: Password
        table_or_query: Table name or SQL query
        is_query: Whether table_or_query is a SQL query
        **options: Additional options
    
    Returns:
        Spark DataFrame
    """
    jdbc_url = f"jdbc:mysql://{host}:{port}/{database}"
    loader = JDBCLoader(
        spark,
        jdbc_url,
        user,
        password,
        "com.mysql.cj.jdbc.Driver",
        options
    )
    
    if is_query:
        return loader.load_query(table_or_query)
    else:
        return loader.load_table(table_or_query)


def load_mssql(
    spark: SparkSession,
    host: str,
    port: int,
    database: str,
    user: str,
    password: str,
    table_or_query: str,
    is_query: bool = False,
    **options
) -> DataFrame:
    """
    Load data from SQL Server database.
    
    Args:
        spark: SparkSession object
        host: SQL Server host
        port: SQL Server port (default 1433)
        database: Database name
        user: Username
        password: Password
        table_or_query: Table name or SQL query
        is_query: Whether table_or_query is a SQL query
        **options: Additional options
    
    Returns:
        Spark DataFrame
    """
    jdbc_url = f"jdbc:sqlserver://{host}:{port};databaseName={database}"
    loader = JDBCLoader(
        spark,
        jdbc_url,
        user,
        password,
        "com.microsoft.sqlserver.jdbc.SQLServerDriver",
        options
    )
    
    if is_query:
        return loader.load_query(table_or_query)
    else:
        return loader.load_table(table_or_query)


def load_oracle(
    spark: SparkSession,
    host: str,
    port: int,
    service_name: str,
    user: str,
    password: str,
    table_or_query: str,
    is_query: bool = False,
    **options
) -> DataFrame:
    """
    Load data from Oracle database.
    
    Args:
        spark: SparkSession object
        host: Oracle host
        port: Oracle port (default 1521)
        service_name: Oracle service name
        user: Username
        password: Password
        table_or_query: Table name or SQL query
        is_query: Whether table_or_query is a SQL query
        **options: Additional options
    
    Returns:
        Spark DataFrame
    """
    jdbc_url = f"jdbc:oracle:thin:@{host}:{port}/{service_name}"
    loader = JDBCLoader(
        spark,
        jdbc_url,
        user,
        password,
        "oracle.jdbc.OracleDriver",
        options
    )
    
    if is_query:
        return loader.load_query(table_or_query)
    else:
        return loader.load_table(table_or_query)
