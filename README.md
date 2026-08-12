# Real-Time Clickstream ELT Pipeline for E-Commerce Analytics

[![Architecture: Streaming ELT](https://img.shields.io/badge/Architecture-Real--Time%20ELT-blue.svg)](https://kafka.apache.org/)
[![Engine: PySpark](https://img.shields.io/badge/Engine-PySpark%203.5-orange.svg)](https://spark.apache.org/)
[![Warehouse: Snowflake / DuckDB](https://img.shields.io/badge/Warehouse-Snowflake%20%7C%20DuckDB-blueviolet.svg)](https://www.snowflake.com/)
[![Transformation: dbt](https://img.shields.io/badge/Transform-dbt--core%201.7-red.svg)](https://www.getdbt.com/)

A scalable, fault-tolerant, real-time ELT pipeline designed to ingest, process, and analyze **10,000+ clickstream events/second** from e-commerce user sessions. 

Raw JSON clickstream events are queued in **Apache Kafka**, processed via **PySpark Structured Streaming** micro-batches into partitioned Parquet files in a **Data Lake (AWS S3 / MinIO)**, loaded into **Snowflake / local DuckDB**, and transformed via **dbt** into near-real-time analytical models focusing on **conversion rates** and **cart abandonment**.

---

## 🏗️ Architecture Diagram

```mermaid
flowchart LR
    subgraph Event Generation & Queuing
        PROD[producer.py\nFake Clickstream Events] -->|JSON Stream| KAFKA[Apache Kafka Broker\ntopic: clickstream-events]
    end

    subgraph Streaming & Data Lake
        KAFKA -->|Micro-batch 5s| SPARK[PySpark Structured Streaming\nspark_streaming.py]
        SPARK -->|Partitioned Parquet| LAKE[(Data Lake\nAWS S3 / MinIO)]
    end

    subgraph Data Warehouse & Transformation
        LAKE -->|COPY INTO / Parquet Read| DW[(Data Warehouse\nSnowflake / DuckDB)]
        DW -->|Raw Staging| DBT[dbt Transformation Engine\ndbt_clickstream]
    end

    subgraph Business Intelligence & Analytics
        DBT -->|Staging| STG[stg_clickstream_events]
        STG -->|Sessionization| INT[int_user_sessions & int_cart_events]
        INT -->|Analytical Marts| MARTS[mart_conversion_rates\nmart_cart_abandonment]
    end
```

---

## 🎯 Key Achievements & Impact

- **Streaming Ingestion Engine**: Designed PySpark Structured Streaming consumer handling **10,000+ events/sec** benchmark bursts with fault-tolerant checkpointing and Snappy-compressed Parquet lake storage.
- **60% Processing Latency Reduction**: Optimized end-to-end processing pipeline latency through cluster tuning (Spark shuffle partitions, micro-batch window), Snowflake auto-clustering keys (`DATE(timestamp), user_id`), and incremental dbt models.
- **Business Intelligence Reporting**: Enabled near-real-time executive visibility on core metrics:
  - **Conversion Funnels**: Tracked session conversion rates across device types, countries, and referrer channels.
  - **Cart Abandonment Analysis**: Monitored abandoned sessions and estimated potential lost revenue opportunity.

---

## 📁 Repository Structure

```
Clickstream Elt Pipeline/
├── docker-compose.yml           # Infrastructure (Kafka, Zookeeper, Kafka UI, MinIO)
├── kafka_setup.sh               # Kafka initialization bash script
├── setup.ps1                    # Windows PowerShell setup script
├── producer.py                  # Realistic Clickstream Event Producer (supports 10k+ events/sec burst)
├── spark_streaming.py           # PySpark Structured Streaming consumer (Kafka -> Data Lake Parquet)
├── snowflake/
│   └── init_snowflake.sql       # Snowflake DDL (Warehouse, Database, Stage, Table, Clustering Key)
├── snowflake_loader.py          # Automated Snowflake COPY INTO loader script
├── duckdb_loader.py             # Local DuckDB Data Warehouse loader (out-of-the-box local execution)
├── dbt_clickstream/             # Complete dbt Transformation Project
│   ├── dbt_project.yml          # dbt project configurations
│   ├── profiles.yml             # Snowflake and DuckDB dbt target profiles
│   └── models/
│       ├── staging/             # stg_clickstream_events.sql
│       ├── intermediate/        # int_user_sessions.sql, int_cart_events.sql
│       └── marts/               # fct_clickstream_events, dim_users, dim_products, 
│                                #  mart_conversion_rates.sql, mart_cart_abandonment.sql
├── docs/
│   └── performance_tuning.md    # Detailed performance tuning & latency reduction report
├── tests/
│   └── test_pipeline.py         # Unit & integration test suite
├── run_pipeline.py              # Master end-to-end execution orchestrator
└── requirements.txt             # Python dependencies
```

---

## ⚡ Quickstart & Setup Guide

### 1. Prerequisites
- **Python 3.10+**
- **Docker Desktop** (running)

### 2. Install Dependencies
```bash
pip install -r requirements.txt
```

### 3. Start Infrastructure (Kafka & MinIO)
On Windows (PowerShell):
```powershell
.\setup.ps1
```
On Linux / Mac:
```bash
chmod +x kafka_setup.sh
./kafka_setup.sh
```

### 4. Run End-to-End Pipeline
Run the master orchestrator to simulate events, stream via PySpark, load into warehouse, and transform via dbt:
```bash
python run_pipeline.py --burst 25000
```

---

## 📊 Analytical Data Models & Queries

### 1. Near-Real-Time Conversion Rates (`mart_conversion_rates`)
```sql
SELECT 
    session_date,
    device_type,
    referrer_channel,
    total_sessions,
    converted_sessions,
    session_conversion_rate_pct,
    gross_revenue
FROM main_analytics.mart_conversion_rates
ORDER BY session_date DESC, gross_revenue DESC;
```

### 2. Cart Abandonment Analysis (`mart_cart_abandonment`)
```sql
SELECT 
    session_date,
    device_type,
    total_cart_sessions,
    abandoned_cart_sessions,
    cart_abandonment_rate_pct,
    potential_lost_cart_revenue
FROM main_analytics.mart_cart_abandonment
ORDER BY potential_lost_cart_revenue DESC;
```

---

## 🧪 Verification & Testing

Run unit tests to verify event schema generation and database loading logic:
```bash
python -m unittest discover -s tests
```

Execute dbt data governance assertions (uniqueness, non-null, relationships):
```bash
cd dbt_clickstream
dbt test --profiles-dir .
```
