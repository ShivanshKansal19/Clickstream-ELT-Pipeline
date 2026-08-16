# Enterprise Directory Structure Proposal & Architectural Guide

## 📌 Executive Summary

This document proposes an **Enterprise-Grade Directory Structure** for the Real-Time Clickstream ELT Pipeline. As data engineering codebases scale, separating concerns between **Infrastructure-as-Code (IaC)**, **Ingestion Source Code (`src/`)**, **dbt Data Transformations**, and **Automated Testing (`tests/`)** ensures maintainability, modularity, and seamless CI/CD integration.

---

## 📂 Proposed vs. Current Directory Comparison

### Current Structure (Flat / Rapid Prototype)
```
Clickstream Elt Pipeline/
├── docker-compose.yml           # Infrastructure in root
├── kafka_setup.sh               # Root scripts
├── setup.ps1
├── producer.py                  # Root application code
├── spark_streaming.py
├── duckdb_loader.py
├── snowflake_loader.py
├── snowflake/
│   └── init_snowflake.sql
├── dbt_clickstream/
├── docs/
├── tests/
└── run_pipeline.py
```

### Proposed Enterprise Structure (Recommended)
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
│   │   ├── kafka_setup.sh       # Unix container startup script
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
│   └── directory_structure.md   # Directory Structure & Refactoring Guide (This File)
│
├── tests/                       # Comprehensive Automated Test Suites
│   ├── unit/                    # Unit Tests (Schema, Event generator)
│   │   ├── test_producer.py
│   │   └── test_loaders.py
│   └── integration/             # End-to-End Pipeline Integration Tests
│       └── test_pipeline.py
│
├── data_lake/                   # Local Parquet Data Lake Staging (Git-ignored)
├── clickstream.duckdb           # Local DuckDB Database File (Git-ignored)
├── run_pipeline.py              # Root convenience CLI entry point
├── requirements.txt             # Project Python Dependencies
└── README.md                    # Root Repository Quickstart & Architectural Overview
```

---

## 🎯 Key Architectural Benefits of the Proposed Structure

### 1. Separation of Concerns
- **Infrastructure (`infra/`)**: Container definitions and DDL scripts are decoupled from python application logic.
- **Source Code (`src/`)**: Python modules are organized into cohesive sub-packages (`producers`, `streaming`, `loaders`), enabling clean package imports:
  ```python
  from src.producers.clickstream_producer import UserSession
  from src.loaders.duckdb_loader import load_parquet_to_duckdb
  ```

### 2. CI/CD & Deployment Readiness (`.github/ workflows`)
- Having a dedicated `.github/workflows/ci.yml` allows automated testing on pull requests:
  - Runs `pytest` on python logic.
  - Runs `dbt test` against a staging database.
  - Enforces SQL and Python code formatting rules (`flake8`, `black`, `sqlfluff`).

### 3. Production Multi-Environment Configuration (`config/`)
- Isolates environment settings (`dev`, `staging`, `prod`) from application code. Environment variables (Snowflake keys, S3 buckets, Kafka bootstrap servers) can be injected cleanly without modifying code files.

---

## 🔄 Recommended Migration Steps

To adopt this structure seamlessly without breaking existing workflows:

1. **Create Directory Package Boundaries**:
   Create `infra/docker/`, `infra/scripts/`, `src/producers/`, `src/streaming/`, and `src/loaders/`.
2. **Move Infrastructure Files**:
   Move `docker-compose.yml`, `kafka_setup.sh`, and `setup.ps1` to `infra/`.
3. **Modularize Python Code**:
   Move `producer.py` to `src/producers/clickstream_producer.py`, `spark_streaming.py` to `src/streaming/spark_consumer.py`, and `duckdb_loader.py` / `snowflake_loader.py` to `src/loaders/`.
4. **Maintain Root Convenience Entrypoint (`run_pipeline.py`)**:
   Keep a lean `run_pipeline.py` in the root directory that imports modules from `src/` so developer commands remain `python run_pipeline.py --burst`.
