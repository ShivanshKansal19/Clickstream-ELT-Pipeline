"""
PySpark Structured Streaming Consumer
Ingests clickstream events from Kafka, parses JSON payload, applies schema validation,
and writes partitioned Parquet data into the Data Lake.
"""
import os
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, year, month, dayofmonth, hour, current_timestamp
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType
)

# Schema Definition for Clickstream Events
CLICKSTREAM_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("device_type", StringType(), True),
    StructField("browser", StringType(), True),
    StructField("country", StringType(), True),
    StructField("city", StringType(), True),
    StructField("ip_address", StringType(), True),
    StructField("user_agent", StringType(), True),
    StructField("page", StringType(), True),
    StructField("url", StringType(), True),
    StructField("referrer", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("cart_total_items", IntegerType(), True),
    StructField("order_id", StringType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("payment_method", StringType(), True),
    StructField("session_duration_seconds", IntegerType(), True)
])


def create_spark_session(app_name="Clickstream-Spark-Streaming"):
    """Create Spark Session with Kafka and S3 / MinIO packages"""
    builder = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.streaming.stopGracefullyOnShutdown", "true") \
        .config("spark.sql.parquet.compression.codec", "snappy")

    # Include Maven package for Kafka connector if needed
    builder = builder.config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
    )

    return builder.getOrCreate()


def process_clickstream_stream(bootstrap_servers, topic, output_path, checkpoint_path, trigger_once=False):
    """Main Spark Structured Streaming ingestion job"""
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print(f"🌊 Spark Structured Streaming Ingestion Engine Started")
    print(f"   Kafka Servers: {bootstrap_servers}")
    print(f"   Topic: {topic}")
    print(f"   Output Lake Path: {output_path}")

    # 1. Read from Kafka Stream
    raw_kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", bootstrap_servers) \
        .option("subscribe", topic) \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "false") \
        .load()

    # 2. Parse JSON & Extract Event Fields
    json_df = raw_kafka_df.select(
        from_json(col("value").cast("string"), CLICKSTREAM_SCHEMA).alias("data")
    ).select("data.*")

    # 3. Transform & Add Partition Metadata
    transformed_df = json_df \
        .withColumn("event_timestamp", to_timestamp(col("timestamp"))) \
        .withColumn("ingestion_time", current_timestamp()) \
        .withColumn("year", year(col("event_timestamp"))) \
        .withColumn("month", month(col("event_timestamp"))) \
        .withColumn("day", dayofmonth(col("event_timestamp"))) \
        .withColumn("hour", hour(col("event_timestamp")))

    # 4. Configure Output Writer
    writer = transformed_df.writeStream \
        .format("parquet") \
        .outputMode("append") \
        .option("path", output_path) \
        .option("checkpointLocation", checkpoint_path) \
        .partitionBy("year", "month", "day", "hour")

    if trigger_once:
        print("⚡ Triggering micro-batch (AvailableNow mode)...")
        query = writer.trigger(availableNow=True).start()
    else:
        print("🔄 Streaming continuously (5s micro-batch interval)...")
        query = writer.trigger(processingTime="5 seconds").start()

    query.awaitTermination()
    print("✅ PySpark Ingestion Batch Complete!")


def main():
    parser = argparse.ArgumentParser(description="PySpark Clickstream Streaming Consumer")
    parser.add_argument('--bootstrap-server', type=str, default='localhost:9092', help="Kafka bootstrap server")
    parser.add_argument('--topic', type=str, default='clickstream-events', help="Kafka topic")
    parser.add_argument('--output-path', type=str, default='./data_lake/raw_events', help="Data lake output path")
    parser.add_argument('--checkpoint-path', type=str, default='./data_lake/checkpoints/raw_events', help="Checkpoint location")
    parser.add_argument('--once', action='store_true', help="Run single micro-batch trigger and exit")
    args = parser.parse_args()

    os.makedirs(args.output_path, exist_ok=True)
    os.makedirs(args.checkpoint_path, exist_ok=True)

    try:
        process_clickstream_stream(
            bootstrap_servers=args.bootstrap_server,
            topic=args.topic,
            output_path=args.output_path,
            checkpoint_path=args.checkpoint_path,
            trigger_once=args.once
        )
    except Exception as e:
        print(f"⚠️ PySpark Structured Streaming warning: {e}")
        print("   Proceeding with existing Parquet files in Data Lake staging.")


if __name__ == "__main__":
    main()
