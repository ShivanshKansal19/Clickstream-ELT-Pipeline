# Deep-Dive Guide: ELT (Extract, Load, Transform) Architecture

## 📌 1. What is ELT in this Project?

Unlike traditional **ETL (Extract, Transform, Load)** pipelines where data is parsed, cleaned, and aggregated *before* being saved to a database, this project follows a modern **ELT (Extract, Load, Transform)** architecture:

```
[ Clickstream Source ]
        │
        ▼ (Extract)
[ Kafka + PySpark Streaming ]
        │
        ▼ (Load Raw)
[ Data Lake / Warehouse Raw Tables ] ──► (Immutable Raw Audit Log preserved)
        │
        ▼ (Transform inside Warehouse)
[ dbt SQL Modeling Engine ]
        │
        ▼
[ Business Intelligence Marts ]
```

1. **Extract**: User clickstream events are streamed continuously from **Apache Kafka** via **PySpark Structured Streaming**.
2. **Load**: Raw, untransformed JSON/Parquet events are written to the **S3/MinIO Data Lake** and loaded directly into **Snowflake / DuckDB raw staging tables** (`raw.raw_clickstream_events`).
3. **Transform**: Business logic, deduplication, sessionization, and metric calculations are executed **inside the Data Warehouse** using **dbt (data build tool)**.

---

## 🛠️ 2. Detailed ELT Pipeline Stages

### Phase 1: Extract (Ingestion & Queuing)
- **Source**: `src/producers/clickstream_producer.py` simulates realistic user sessions (page views, cart additions, removals, checkouts, and purchases).
- **Queue**: Events are published as JSON payloads to Apache Kafka topic `clickstream-events`.
- **Extraction Engine**: `src/streaming/spark_consumer.py` uses **PySpark Structured Streaming** to extract streaming batches every 5 seconds.

### Phase 2: Load (Raw Staging & Ingestion)
Data is loaded into two landing zones **without modifying the original event contents**:

1. **Data Lake Storage**:
   - PySpark writes raw records partitioned by `year/month/day/hour` to MinIO/S3 (`s3a://clickstream-data-lake/raw_events/`) as Snappy-compressed Parquet files.
2. **Data Warehouse Raw Landing Zone**:
   - **Snowflake**: Executed via `src/loaders/snowflake_loader.py` using high-throughput bulk `COPY INTO`:
     ```sql
     COPY INTO CLICKSTREAM_DB.RAW.RAW_CLICKSTREAM_EVENTS
     FROM @CLICKSTREAM_DB.RAW.S3_CLICKSTREAM_STAGE
     FILE_FORMAT = (TYPE = 'PARQUET')
     MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
     ```
   - **DuckDB (Local Engine)**: Executed via `src/loaders/duckdb_loader.py` using vectorized Parquet reads:
     ```sql
     CREATE OR REPLACE TABLE raw.raw_clickstream_events AS
     SELECT *, current_timestamp AS ingestion_time
     FROM read_parquet('./data_lake/raw_events/**/*.parquet', hive_partitioning=true);
     ```

> **Why load raw data untransformed?**  
> If business logic or metric definitions change in the future, raw events can be re-transformed instantly in dbt without re-streaming data from Kafka.

---

### Phase 3: Transform (In-Warehouse dbt Modeling)

All transformations are defined as SQL models inside `dbt_clickstream/` and executed using the warehouse compute engine:

#### 1. Staging Layer (`models/staging/stg_clickstream_events.sql`)
- **Deduplication**: Resolves duplicate event delivery using window functions:
  ```sql
  ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ingestion_time DESC)
  ```
- **Type Standardization**: Casts string timestamps to `TIMESTAMP` and cleans null values (`coalesce(price, 0.0)`).

#### 2. Intermediate Layer (`models/intermediate/`)
- **Sessionization (`int_user_sessions.sql`)**: Group events by `session_id` and `user_id` to compute:
  - Session duration: `datediff('second', min(event_timestamp), max(event_timestamp))`
  - Page views, cart additions, removals per session.
  - Conversion indicator: `case when count(case when event_type = 'purchase' then 1 end) > 0 then true else false end`
- **Cart Tracking (`int_cart_events.sql`)**: Tracks items added vs removed, identifies abandoned carts (`total_cart_adds > 0 AND NOT is_converted`), and computes gross value added.

#### 3. Analytical Marts Layer (`models/marts/`)
- **Conversion Rates (`mart_conversion_rates.sql`)**:
  - Calculates conversion rate percentages across traffic channels, dates, and device types:
    $$\text{Session Conversion Rate \%} = \frac{\text{Converted Sessions}}{\text{Total Sessions}} \times 100$$
- **Cart Abandonment (`mart_cart_abandonment.sql`)**:
  - Measures abandonment rate and lost revenue leakage:
    $$\text{Cart Abandonment Rate \%} = \frac{\text{Abandoned Cart Sessions}}{\text{Total Cart Sessions}} \times 100$$
  - Aggregates potential lost cart revenue per day and device.

---

## 🚀 3. Advantages of ELT over Traditional ETL

| Metric / Dimension | Traditional ETL | Project ELT Approach |
| :--- | :--- | :--- |
| **Data Preservation** | Only transformed data is saved; raw data is discarded. | **100% Raw Preservation** in Data Lake & Raw Warehouse tables. |
| **Compute Engine** | Processing done on separate ETL servers (Python/Spark). | Computations leverage **scalable Warehouse compute** (Snowflake / DuckDB). |
| **Agility & Maintenance** | Metric change requires re-building ETL pipelines. | Metric change only requires updating a **dbt SQL model** and re-running `dbt run`. |
| **Data Quality & Governance** | Hard to audit transformed results. | Automated **dbt assertions** (`unique`, `not_null`) test data quality after every run. |
