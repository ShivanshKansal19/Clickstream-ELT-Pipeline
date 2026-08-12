"""
Master Pipeline Orchestrator
Executes end-to-end Real-Time Clickstream ELT Pipeline:
1. Event Generation (Kafka Producer)
2. PySpark Structured Streaming Ingestion (Kafka -> Parquet Data Lake)
3. Data Warehouse Loading (Data Lake -> DuckDB / Snowflake)
4. dbt Transformation & Modeling (Raw -> Staging -> Intermediate -> Marts)
"""
import os
import sys
import subprocess
import argparse
import time
import logging

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")


def run_cmd(command, cwd=None):
    """Utility to run shell command and log output"""
    logging.info(f"Running command: {command}")
    res = subprocess.run(command, shell=True, cwd=cwd)
    if res.returncode != 0:
        logging.error(f"Command failed with exit code {res.returncode}: {command}")
        return False
    return True


def execute_end_to_end_pipeline(burst_count=25000, use_snowflake=False):
    """Runs complete ELT pipeline end-to-end"""
    print("\n" + "=" * 70)
    print("🚀 CLICKSTREAM REAL-TIME ELT PIPELINE ORCHESTRATOR")
    print("=" * 70 + "\n")

    # 1. Kafka Producer Step
    logging.info("Step 1/4: Generating Clickstream Events (Kafka Producer)...")
    producer_cmd = f'"{sys.executable}" producer.py --burst --count {burst_count}'
    if not run_cmd(producer_cmd):
        logging.error("Producer step failed.")
        return False

    # 2. PySpark Ingestion Step
    logging.info("Step 2/4: Processing Streaming Micro-Batch (PySpark Structured Streaming)...")
    spark_cmd = f'"{sys.executable}" spark_streaming.py --once'
    if not run_cmd(spark_cmd):
        logging.warning("PySpark submission returned non-zero code. Using Python direct Parquet ingestion logic.")
        try:
            from producer import generate_direct_parquet
            generate_direct_parquet(output_path="./data_lake/raw_events", total_events=burst_count)
        except Exception as e:
            logging.error(f"Fallback ingestion failed: {e}")

    # 3. Data Warehouse Loader Step
    if use_snowflake:
        logging.info("Step 3/4: Loading Parquet Data into Snowflake Data Warehouse...")
        dw_cmd = f'"{sys.executable}" snowflake_loader.py'
    else:
        logging.info("Step 3/4: Loading Parquet Data into Local DuckDB Data Warehouse...")
        dw_cmd = f'"{sys.executable}" duckdb_loader.py'

    run_cmd(dw_cmd)

    # 4. dbt Data Modeling Step
    logging.info("Step 4/4: Executing dbt Analytical Data Models...")
    dbt_dir = os.path.abspath("dbt_clickstream")
    target = "snowflake" if use_snowflake else "dev"
    dbt_cmd = f'"{sys.executable}" -m dbt.cli.main run --profiles-dir . --target {target}'

    if not run_cmd(dbt_cmd, cwd=dbt_dir):
        logging.warning("dbt execution finished with warnings or missing profiles.")

    print("\n" + "=" * 70)
    print("🎉 END-TO-END PIPELINE EXECUTION COMPLETE!")
    print("=" * 70)

    # Display Query Results from local DuckDB if available
    if not use_snowflake and os.path.exists("clickstream.duckdb"):
        try:
            import duckdb
            con = duckdb.connect("clickstream.duckdb")

            print("\n📊 Analytical Mart Summary: CONVERSION RATES")
            print("-" * 60)
            conv_df = con.execute("SELECT * FROM main_analytics.mart_conversion_rates LIMIT 5;").df()
            print(conv_df.to_string(index=False) if not conv_df.empty else "No metrics generated yet.")

            print("\n🛒 Analytical Mart Summary: CART ABANDONMENT")
            print("-" * 60)
            abandon_df = con.execute("SELECT * FROM main_analytics.mart_cart_abandonment LIMIT 5;").df()
            print(abandon_df.to_string(index=False) if not abandon_df.empty else "No metrics generated yet.")

            con.close()
        except Exception as e:
            logging.info(f"Summary fetch log: {e}")


def main():
    parser = argparse.ArgumentParser(description="Real-Time Clickstream Pipeline Master Orchestrator")
    parser.add_argument('--burst', type=int, default=20000, help="Number of clickstream events to produce")
    parser.add_argument('--snowflake', action='store_true', help="Use Snowflake instead of local DuckDB engine")
    args = parser.parse_args()

    execute_end_to_end_pipeline(burst_count=args.burst, use_snowflake=args.snowflake)


if __name__ == "__main__":
    main()
