"""
Snowflake Data Warehouse Loader Module
Executes automated COPY INTO commands to ingest raw Parquet events from Data Lake (S3) into Snowflake.
"""
import os
import argparse
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

try:
    import snowflake.connector
except ImportError:
    snowflake = None


def load_data_to_snowflake(account, user, password, database, schema, warehouse, stage_name):
    """Connects to Snowflake and triggers COPY INTO statement"""
    if snowflake is None:
        logging.error("snowflake-connector-python is not installed. Install via: pip install snowflake-connector-python")
        return False

    logging.info(f"Connecting to Snowflake account: {account}...")

    ctx = snowflake.connector.connect(
        user=user,
        password=password,
        account=account,
        warehouse=warehouse,
        database=database,
        schema=schema
    )

    cursor = ctx.cursor()

    copy_sql = f"""
    COPY INTO {database}.{schema}.RAW_CLICKSTREAM_EVENTS
    FROM @{database}.{schema}.{stage_name}
    MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
    FILE_FORMAT = (TYPE = 'PARQUET')
    ON_ERROR = 'CONTINUE';
    """

    try:
        logging.info("Executing Snowflake COPY INTO statement...")
        cursor.execute(copy_sql)
        results = cursor.fetchall()
        for row in results:
            logging.info(f"Loaded File: {row[0]} | Status: {row[1]} | Rows Parsed: {row[2]} | Rows Loaded: {row[3]}")
        return True

    except Exception as e:
        logging.error(f"Failed to copy data into Snowflake: {e}")
        return False

    finally:
        cursor.close()
        ctx.close()


def main():
    parser = argparse.ArgumentParser(description="Snowflake Data Loader")
    parser.add_argument('--account', type=str, default=os.getenv('SNOWFLAKE_ACCOUNT', 'xy12345.us-east-1'))
    parser.add_argument('--user', type=str, default=os.getenv('SNOWFLAKE_USER', 'CLICKSTREAM_USER'))
    parser.add_argument('--password', type=str, default=os.getenv('SNOWFLAKE_PASSWORD', ''))
    parser.add_argument('--database', type=str, default='CLICKSTREAM_DB')
    parser.add_argument('--schema', type=str, default='RAW')
    parser.add_argument('--warehouse', type=str, default='CLICKSTREAM_WH')
    parser.add_argument('--stage', type=str, default='S3_CLICKSTREAM_STAGE')
    args = parser.parse_args()

    if not args.password:
        logging.warning("No SNOWFLAKE_PASSWORD set. Set environment variables to run cloud loader.")
        return

    load_data_to_snowflake(
        account=args.account,
        user=args.user,
        password=args.password,
        database=args.database,
        schema=args.schema,
        warehouse=args.warehouse,
        stage_name=args.stage
    )


if __name__ == "__main__":
    main()
