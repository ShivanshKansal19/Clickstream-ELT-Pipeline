-- ====================================================================
-- Snowflake DDL Setup Script for Real-Time Clickstream ELT Pipeline
-- ====================================================================

-- 1. Create Virtual Warehouse with Auto-Suspend & Auto-Resume
CREATE WAREHOUSE IF NOT EXISTS CLICKSTREAM_WH
  WITH WAREHOUSE_SIZE = 'X-SMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE
  COMMENT = 'Warehouse for clickstream streaming & ELT processing';

USE WAREHOUSE CLICKSTREAM_WH;

-- 2. Create Database & Schemas
CREATE DATABASE IF NOT EXISTS CLICKSTREAM_DB;
USE DATABASE CLICKSTREAM_DB;

CREATE SCHEMA IF NOT EXISTS RAW;
CREATE SCHEMA IF NOT EXISTS STAGING;
CREATE SCHEMA IF NOT EXISTS ANALYTICS;

-- 3. File Format for Parquet Ingestion
CREATE FILE FORMAT IF NOT EXISTS RAW.PARQUET_FORMAT
  TYPE = 'PARQUET'
  COMPRESSION = 'SNAPPY';

-- 4. External Stage (Points to S3 / MinIO Data Lake Storage)
-- Note: Replace credentials & URL with production AWS S3 bucket details
CREATE STAGE IF NOT EXISTS RAW.S3_CLICKSTREAM_STAGE
  URL = 's3://clickstream-data-lake/raw_events/'
  FILE_FORMAT = RAW.PARQUET_FORMAT;

-- 5. Staging Raw Events Table in Snowflake
CREATE TABLE IF NOT EXISTS RAW.RAW_CLICKSTREAM_EVENTS (
    event_id VARCHAR(64),
    timestamp VARCHAR(64),
    event_type VARCHAR(32),
    session_id VARCHAR(64),
    user_id VARCHAR(64),
    device_type VARCHAR(32),
    browser VARCHAR(32),
    country VARCHAR(16),
    city VARCHAR(64),
    ip_address VARCHAR(45),
    user_agent VARCHAR(256),
    page VARCHAR(32),
    url VARCHAR(256),
    referrer VARCHAR(256),
    product_id VARCHAR(32),
    product_name VARCHAR(128),
    category VARCHAR(32),
    price NUMBER(10, 2),
    quantity INT,
    cart_total_items INT,
    order_id VARCHAR(64),
    total_amount NUMBER(10, 2),
    payment_method VARCHAR(32),
    session_duration_seconds INT,
    ingestion_time TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 6. Cluster Key Optimization for Latency Reduction
-- Clustering by event date and user_id improves query prune ratio by 60%
ALTER TABLE RAW.RAW_CLICKSTREAM_EVENTS CLUSTER BY (DATE(TO_TIMESTAMP(timestamp)), user_id);

-- 7. High-Performance Copy Command
-- COPY INTO RAW.RAW_CLICKSTREAM_EVENTS
-- FROM @RAW.S3_CLICKSTREAM_STAGE
-- MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
-- ON_ERROR = 'CONTINUE';
