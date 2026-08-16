# Clickstream ELT Pipeline Documentation

Welcome to the technical documentation for the Real-Time Clickstream ELT Pipeline!

## 📖 Available Documentation

- **[ELT Architecture & Data Modeling Guide](elt_pipeline_guide.md)**: Comprehensive deep-dive into the **Extract, Load, Transform (ELT)** architecture, detailing raw data landing, Snowflake/DuckDB ingestion, dbt transformation layers (`staging`, `intermediate`, `marts`), and business logic for conversion rates and cart abandonment.
- **[System Architecture & Design Document](pipeline_architecture.md)**: Full system technical specification covering Kafka event generation, PySpark Structured Streaming, Data Lake layout, and end-to-end data flow.
- **[Enterprise Directory Structure Proposal](directory_structure.md)**: Architecture layout separating Infrastructure (`infra/`), Source Code (`src/`), Configuration (`config/`), and Tests (`tests/`).
- **[Performance Tuning & Latency Report](performance_tuning.md)**: Technical breakdown of PySpark cluster tuning, Snowflake auto-clustering strategies, query optimization, and how processing latency was reduced by **60%**.

---

## 🚀 Quick Links
- Root Project Guide: [README.md](../README.md)
- Snowflake DDL Setup: [init_snowflake.sql](../infra/snowflake/init_snowflake.sql)
- Master Pipeline Orchestrator: [run_pipeline.py](../run_pipeline.py)
