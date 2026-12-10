# End-to-End E-Commerce Data Engineering Pipeline

An end-to-end ETL data pipeline built on the **Olist Brazilian E-Commerce** dataset (~100k+ records across 9 relational tables), implementing a **Medallion Architecture** (`bronze`, `silver`, `gold`) with PostgreSQL, Docker, Python, and PySpark.

## Architecture Overview

- **Bronze Layer (`src/ingest_bronze.py`):** Automated ingestion of all 9 raw multi-table CSV datasets into a containerized PostgreSQL database (`medallion_db`) using `pandas` and `SQLAlchemy`.
- **Silver Layer (`src/transform_silver.py`):** Data cleaning, null handling, schema enforcement, type casting, deduplication, and lookup joins using **PySpark**.
- **Gold Layer *(Planned)*:** Analytical aggregations, multi-table joins, and business KPI tables for reporting.

## Project Status (Work in Progress)

- [x] Docker & PostgreSQL Medallion setup (`bronze`, `silver`, `gold` schemas)
- [x] Automated Bronze layer ingestion (all 9 Olist CSV datasets)
- [x] PySpark integration & core Silver tables (`customers`, `orders`, `order_items`, `products` enriched with English category translations)
- [ ] Remaining Silver tables (`order_payments`, `order_reviews`, `sellers`, `geolocation`) *(In progress)*
- [ ] Gold layer dimensional modeling (Star Schema) & business KPI aggregations

## Tech Stack

- **Languages:** Python, SQL
- **Data Processing:** PySpark, Pandas
- **Database:** PostgreSQL (containerized via Docker Compose)
- **Tools:** Git, DBeaver

## Project Structure

    ├── docker/
    │   └── docker-compose.yml   # PostgreSQL container configuration
    ├── src/
    │   ├── ingest_bronze.py     # Raw CSV to PostgreSQL Bronze ingestion
    │   └── transform_silver.py  # PySpark cleaning & Silver transformations
    ├── README.md
    └── .gitignore

## Quick Start

1. **Start the PostgreSQL container:**
   `docker-compose -f docker/docker-compose.yml up -d`
2. **Run Bronze ingestion:**
   `python src/ingest_bronze.py`
3. **Run Silver transformations:**
   `python src/transform_silver.py`