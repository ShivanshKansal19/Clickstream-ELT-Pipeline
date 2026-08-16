# Enterprise Directory Architecture Guide

## 📌 Repository Organization Overview

The **Real-Time Clickstream ELT Pipeline** follows an enterprise data engineering layout. By decoupling **Infrastructure-as-Code (IaC)**, **Ingestion Source Code (`src/`)**, **dbt Data Transformations**, and **Automated Testing (`tests/`)**, the project ensures high modularity, maintainability, and seamless CI/CD integration.

---

## 📂 Active Enterprise Directory Layout

```
Clickstream Elt Pipeline/
├── .github/                     # Automated CI/CD Pipelines
│   └── workflows/
│       └── ci.yml               # GitHub Actions for dbt test, pytest, and linting
│
├── config/                      # Global Configurations & Environment Variables
│   ├── dbt_profiles.yml         # dbt Target Profiles
│   └── settings.yaml            # Ingestion & Streaming Configs
│
├── infra/                       # Infrastructure-as-Code & Container Setup
│   ├── docker/
│   │   └── docker-compose.yml   # Kafka, Zookeeper, MinIO, Kafka UI stack
│   ├── scripts/
│   │   └── setup.ps1            # Windows PowerShell setup script
│   └── snowflake/
│       └── init_snowflake.sql   # Snowflake DDL, Stages, and Warehouses
│
├── src/                         # Modular Python Package
│   ├── __init__.py
│   ├── producers/               # Ingestion & Event Stream Generators
│   │   ├── __init__.py
│   │   └── clickstream_producer.py
│   ├── streaming/               # PySpark Streaming Engines
│   │   ├── __init__.py
│   │   └── spark_consumer.py
│   ├── loaders/                 # Data Warehouse Ingestion Engines
│   │   ├── __init__.py
│   │   ├── duckdb_loader.py
│   │   └── snowflake_loader.py
│   └── orchestrator.py          # Master Execution Logic
│
├── dbt_clickstream/             # dbt Data Transformation Framework
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
│       ├── staging/             # Data cleaning & deduplication
│       ├── intermediate/        # Sessionization & cart activity
│       └── marts/               # Conversion rates & cart abandonment BI reports
│
├── docs/                        # Architecture & System Documentation
│   ├── README.md                # Documentation Index
│   ├── pipeline_architecture.md # Technical Architecture & Data Flow Guide
│   ├── performance_tuning.md    # Spark & Warehouse Performance Optimization
│   └── directory_structure.md   # Directory Layout & Module Reference (This File)
│
├── tests/                       # Comprehensive Automated Test Suites
│   ├── unit/                    # Unit Tests
│   └── integration/             # End-to-End Pipeline Integration Tests
│       └── test_pipeline.py
│
├── data_lake/                   # Local Parquet Data Lake Staging (Git-ignored)
├── clickstream.duckdb           # Local DuckDB Database File (Git-ignored)
├── run_pipeline.py              # Root CLI entry point launcher
├── requirements.txt             # Project Python Dependencies
└── README.md                    # Root Repository Quickstart & Architectural Overview
```

---

## 🎯 Key Design Features

### 1. Module Decoupling
- **Infrastructure (`infra/`)**: Docker containers and Snowflake DDL scripts are isolated from python application logic.
- **Source Code (`src/`)**: Python modules are organized into cohesive sub-packages (`producers`, `streaming`, `loaders`), enabling clean package imports:
  ```python
  from src.producers.clickstream_producer import UserSession
  from src.loaders.duckdb_loader import load_parquet_to_duckdb
  ```

### 2. Execution Commands Reference
- **Run Full Pipeline**: `python run_pipeline.py --burst 25000`
- **Run Event Producer**: `python -m src.producers.clickstream_producer --burst`
- **Run Spark Streaming**: `python -m src.streaming.spark_consumer --once`
- **Run Warehouse Loader**: `python -m src.loaders.duckdb_loader`
- **Run Tests**: `python -m unittest discover -s tests`
