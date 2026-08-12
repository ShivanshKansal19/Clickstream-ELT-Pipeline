"""
Local DuckDB Data Loader
Reads Parquet files from local Data Lake staging and loads them into a local DuckDB database
(clickstream.duckdb) to support instant local dbt execution without Snowflake credentials.
"""
import os
import glob
import argparse
import logging
try:
    import duckdb
except ImportError:
    duckdb = None

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")


def load_parquet_to_duckdb(data_lake_path="./data_lake/raw_events", db_path="clickstream.duckdb"):
    """Reads all Parquet files recursively and creates/populates raw_clickstream_events table"""
    if duckdb is None:
        logging.error("duckdb python package is not installed. Install via pip install duckdb")
        return False

    search_pattern = os.path.join(data_lake_path, "**", "*.parquet")
    files = glob.glob(search_pattern, recursive=True)

    if not files:
        logging.warning(f"No Parquet files found in {data_lake_path}. Using fallback JSON generator if needed.")
        return False

    logging.info(f"Found {len(files)} Parquet files in Data Lake staging.")
    con = duckdb.connect(db_path)

    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw;")

        # Create or replace raw table directly from Parquet files
        parquet_glob = os.path.join(data_lake_path, "**", "*.parquet").replace("\\", "/")

        try:
            query = f"""
            CREATE OR REPLACE TABLE raw.raw_clickstream_events AS
            SELECT
                event_id,
                timestamp,
                event_type,
                session_id,
                user_id,
                device_type,
                browser,
                country,
                city,
                ip_address,
                user_agent,
                page,
                url,
                referrer,
                product_id,
                product_name,
                category,
                price,
                quantity,
                cart_total_items,
                order_id,
                total_amount,
                payment_method,
                session_duration_seconds,
                current_timestamp AS ingestion_time
            FROM read_parquet('{parquet_glob}', hive_partitioning=true);
            """
            con.execute(query)
        except Exception:
            query = f"""
            CREATE OR REPLACE TABLE raw.raw_clickstream_events AS
            SELECT
                event_id,
                timestamp,
                event_type,
                session_id,
                user_id,
                device_type,
                browser,
                country,
                city,
                ip_address,
                user_agent,
                page,
                url,
                referrer,
                product_id,
                product_name,
                category,
                price,
                quantity,
                cart_total_items,
                order_id,
                total_amount,
                payment_method,
                session_duration_seconds,
                current_timestamp AS ingestion_time
            FROM read_parquet('{parquet_glob}', hive_partitioning=false);
            """
            con.execute(query)

        count = con.execute("SELECT COUNT(*) FROM raw.raw_clickstream_events;").fetchone()[0]
        logging.info(f"✅ Successfully loaded {count:,} raw clickstream events into DuckDB ('{db_path}')")
        return True

    except Exception as e:
        logging.error(f"Failed to load Parquet files into DuckDB: {e}")
        return False

    finally:
        con.close()


def main():
    parser = argparse.ArgumentParser(description="DuckDB Local Data Loader")
    parser.add_argument('--data-lake-path', type=str, default='./data_lake/raw_events')
    parser.add_argument('--db-path', type=str, default='clickstream.duckdb')
    args = parser.parse_args()

    load_parquet_to_duckdb(args.data_lake_path, args.db_path)


if __name__ == "__main__":
    main()
