# Clickstream ELT Pipeline Documentation

Welcome to the technical documentation for the Real-Time Clickstream ELT Pipeline!

## 📖 Available Documentation

- **[System Architecture & Design Document](pipeline_architecture.md)**: Comprehensive architectural guide covering Kafka event generation, PySpark Structured Streaming, Data Lake layout, Snowflake & DuckDB data warehousing, and dbt analytical data models (`mart_conversion_rates`, `mart_cart_abandonment`).
- **[Enterprise Directory Structure Proposal](directory_structure.md)**: Recommended enterprise directory layout separating Infrastructure (`infra/`), Source Code (`src/`), Configuration (`config/`), and Tests (`tests/`) with refactoring roadmap.
- **[Performance Tuning & Latency Report](performance_tuning.md)**: Technical breakdown of PySpark cluster tuning, Snowflake auto-clustering strategies, query optimization, and how processing latency was reduced by **60%**.

---

## 🚀 Quick Links
- Root Project Guide: [README.md](../README.md)
- Snowflake DDL Setup: [init_snowflake.sql](../snowflake/init_snowflake.sql)
- Master Pipeline Orchestrator: [run_pipeline.py](../run_pipeline.py)
