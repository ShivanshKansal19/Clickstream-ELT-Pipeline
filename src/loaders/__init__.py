"""
Clickstream Loaders Sub-package
"""
from .duckdb_loader import load_parquet_to_duckdb
from .snowflake_loader import load_data_to_snowflake

__all__ = ["load_parquet_to_duckdb", "load_data_to_snowflake"]
