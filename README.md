# E-Commerce ETL Pipeline & Data Warehouse

![Python](https://img.shields.io/badge/Python-3.11-blue)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-14-336791)
![Pandas](https://img.shields.io/badge/Pandas-Data%20Processing-150458)
![SQL](https://img.shields.io/badge/SQL-Data%20Engineering-orange)
![Tests](https://img.shields.io/badge/Verified%20Tests-147%20Passed-brightgreen)
![Status](https://img.shields.io/badge/Status-In%20Development-yellow)

## Project Overview

An end-to-end data engineering project that transforms raw
Brazilian e-commerce data into a structured PostgreSQL data
warehouse using Python and SQL.

The project demonstrates data extraction, transformation,
bulk loading, dimensional modeling, incremental processing,
transaction management, data quality validation, audit logging,
and database performance optimization.

## Business Problem

E-commerce businesses generate large volumes of transactional
data across customers, orders, products, sellers, payments,
reviews, and geographical locations.

Raw datasets are often fragmented, inconsistent, duplicated,
and unsuitable for direct analytical consumption.

This project builds a centralized data warehouse that prepares
reliable data for business intelligence and analytical reporting.

## Project Objectives

- Build a modular and reusable ETL pipeline.
- Process more than 1.5 million source records.
- Implement dimensional data modeling.
- Maintain data quality and referential integrity.
- Optimize database loading using PostgreSQL COPY.
- Implement transactional full-refresh loading.
- Demonstrate incremental loading using watermarks and UPSERT.
- Preserve surrogate keys during incremental updates.
- Implement persistent audit logging.
- Optimize analytical SQL queries.
- Validate pipeline outputs through automated testing.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.11 | Pipeline development |
| PostgreSQL 14 | Data warehouse |
| SQL | Data modeling, validation and optimization |
| Pandas | Data extraction and transformation |
| NumPy | Numerical operations |
| SQLAlchemy | Database connection management |
| Psycopg2 | PostgreSQL operations and bulk loading |
| Python-dotenv | Environment configuration |
| Pytest | Automated testing |
| Git and GitHub | Version control |
| Anaconda | Environment management |

## Dataset

The project uses the Brazilian E-Commerce Public Dataset
by Olist.

Dataset source:
https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

The dataset contains historical e-commerce transactions
from 2016 to 2018.

| Dataset | Source Records |
|---|---:|
| Customers | 99,441 |
| Orders | 99,441 |
| Order Items | 112,650 |
| Products | 32,951 |
| Sellers | 3,095 |
| Payments | 103,886 |
| Reviews | 99,224 |
| Geolocation | 1,000,163 |
| Category Translation | 71 |
| **Total** | **1,550,922** |

Raw and processed datasets are excluded from version control.
Download the original dataset and place the nine CSV files
inside the data/raw directory.

## System Architecture

```mermaid
flowchart TD
    A[Olist CSV Datasets] --> B[Python Extraction]
    B --> C[Schema and Record Validation]
    C --> D[Python Transformation]
    D --> E[Processed CSV Files]
    C --> F[PostgreSQL Staging]
    E --> G[Dimension Loading]
    G --> H[Surrogate Key Mapping]
    H --> I[Fact Loading]
    I --> J[PostgreSQL Data Warehouse]
    F --> K[Data Reconciliation]
    J --> K
    K --> L[Business Analytics - Planned]
    B -.-> M[Execution Logs]
    D -.-> M
    I -.-> N[Database Audit Logs]
    J --> O[SQL Performance Optimization]
    J --> P[Incremental Demonstration]
    Q[Simulated Source Changes] --> P
    P --> R[Watermark and UPSERT]
    R --> S[Incremental Customer and Order Tables]
    R -.-> N
```

## Data Warehouse Design

The project uses a fact constellation schema with multiple
fact tables sharing common dimensions.

### Database Schemas

| Schema | Purpose | Tables |
|---|---|---:|
| staging | Source data storage | 9 |
| warehouse | Analytical data model | 9 |
| audit | Pipeline execution and quality logs | 3 |
| incremental | Incremental loading demonstration | 5 |

### Dimension Tables

| Table | Grain | Records |
|---|---|---:|
| dim_customer | One source customer ID | 99,441 |
| dim_product | One product | 32,951 |
| dim_seller | One seller | 3,095 |
| dim_date | One calendar date | 1,096 |
| dim_geolocation | One ZIP code prefix | 19,011 |
| **Total** | | **155,594** |

### Fact Tables

| Table | Grain | Records |
|---|---|---:|
| fact_orders | One order | 99,441 |
| fact_sales | One order item | 112,650 |
| fact_payments | One payment transaction | 103,886 |
| fact_reviews | One review and order combination | 99,224 |
| **Total** | | **415,201** |

### Warehouse Relationships

```mermaid
erDiagram
    DIM_GEOLOCATION ||--o{ DIM_CUSTOMER : locates
    DIM_GEOLOCATION ||--o{ DIM_SELLER : locates
    DIM_CUSTOMER ||--o{ FACT_ORDERS : places
    DIM_DATE ||--o{ FACT_ORDERS : dates
    FACT_ORDERS ||--o{ FACT_SALES : contains
    FACT_ORDERS ||--o{ FACT_PAYMENTS : receives
    FACT_ORDERS ||--o{ FACT_REVIEWS : receives
    DIM_CUSTOMER ||--o{ FACT_SALES : purchases
    DIM_PRODUCT ||--o{ FACT_SALES : describes
    DIM_SELLER ||--o{ FACT_SALES : supplies
    DIM_DATE ||--o{ FACT_SALES : dates
    DIM_CUSTOMER ||--o{ FACT_PAYMENTS : pays
    DIM_DATE ||--o{ FACT_PAYMENTS : dates
    DIM_CUSTOMER ||--o{ FACT_REVIEWS : reviews
    DIM_DATE ||--o{ FACT_REVIEWS : dates
```

## ETL Pipeline

### 1. Data Extraction

- Extracts data from nine CSV datasets.
- Supports chunk-based processing.
- Validates source file availability.
- Validates column names and data types.
- Preserves leading zeros in ZIP codes.
- Reconciles extracted record counts.
- Records execution time and extraction metrics.

### 2. Data Transformation

- Handles missing values.
- Removes duplicate geolocation records.
- Normalizes text and geographical attributes.
- Validates primary and foreign keys.
- Translates Portuguese product categories.
- Corrects inconsistent column names.
- Generates calendar dimension attributes.
- Calculates delivery duration and delivery delay.
- Aggregates geographical coordinates by ZIP code.
- Preserves valid orders without items or payments.
- Reconciles monetary values before and after transformation.

### 3. Data Loading

- PostgreSQL COPY-based bulk loading.
- Chunk-based staging ingestion.
- Dimension-first loading strategy.
- Natural-to-surrogate key mapping.
- Fact table loading.
- Primary key and foreign key enforcement.
- Transaction management.
- Atomic full-refresh loading.
- Rollback and failure injection.
- Persistent execution audit logging.

## Incremental Data Loading

The project includes an incremental loading demonstration
for customer dimensions and order facts.

The original Olist dataset is static. Incoming changes are
simulated using a PostgreSQL source change table.

The incremental demonstration operates in a separate schema
to preserve the original warehouse snapshot.

### Incremental Features

- Persistent low and high watermarks.
- Sequential source change identifiers.
- Unique source event identifiers.
- Incremental extraction.
- Insert, update and unchanged event classification.
- PostgreSQL ON CONFLICT DO UPDATE.
- Slowly Changing Dimension Type 1.
- Stable surrogate keys.
- Transactional watermark updates.
- Duplicate event protection.
- No-change batch handling.
- Failure injection and recovery.
- Incremental batch metrics and audit logging.

```mermaid
flowchart TD
    A[Source Change Events] --> B[Read Last Watermark]
    B --> C[Determine High Watermark]
    C --> D[Extract Unprocessed Events]
    D --> E[Transform and Validate]
    E --> F[Customer Dimension UPSERT]
    F --> G[Order Fact UPSERT]
    G --> H[Data Quality Validation]
    H --> I{Validation Successful?}
    I -->|Yes| J[Update Watermark]
    J --> K[Commit Data and Success Audit]
    I -->|No| L[Rollback Transaction]
    L --> M[Preserve Previous Watermark]
    M --> N[Retry Failed Batch]
```

## Data Quality and Engineering Challenges

### Duplicate Geolocation Records

Identified and removed 261,831 exact duplicate geographical
records.

Applied a geographical bounding-box heuristic to reject
27 coordinate outliers.

Aggregated valid geographical data into 19,011 unique
ZIP code prefixes.

### Missing Product Categories

Preserved 610 products with missing categories using an
unknown category.

Added manual translations for two untranslated categories
covering 13 products.

### Orders Without Items

Identified 775 orders without associated order items.

Preserved these orders in the order fact table without
creating artificial sales records.

### Multiple Payment Transactions

Designed a separate payment fact table to avoid double
counting caused by joining multiple payments with multiple
order items.

### Surrogate Key Management

Mapped natural source identifiers to warehouse-generated
surrogate keys.

The incremental demonstration preserves existing surrogate
keys when dimension and fact attributes are updated.

### Transaction Failures

Implemented atomic full-refresh loading and controlled
failure injection to demonstrate transaction rollback.

Incremental target changes, watermark updates, and successful
audit finalization are committed in the same transaction.

## Data Reconciliation

| Metric | Validated Result |
|---|---:|
| Extracted source records | 1,550,922 |
| Staging records | 1,550,922 |
| Dimension records | 155,594 |
| Fact records | 415,201 |
| Warehouse records | 570,795 |
| Total staging and warehouse records | 2,121,717 |

### Monetary Reconciliation

All monetary values are denominated in Brazilian reais (BRL).

| Metric | Amount (BRL) |
|---|---:|
| Total item prices | 13,591,643.70 |
| Total freight value | 2,251,909.54 |
| Total item prices and freight | 15,843,553.24 |
| Total recorded payments | 16,008,872.12 |

Recorded payments and item totals are separate measures.
They should not be interpreted as realized revenue or profit.

## SQL Performance Optimization

Implemented seven additional B-tree indexes, including a
composite index on order status and purchase date.

Query performance was measured using:

- EXPLAIN ANALYZE
- PostgreSQL execution plans
- Buffer statistics
- Five measured executions per query per phase
- Median execution time

### Benchmark Results

| Query | Before (ms) | After (ms) | Reduction |
|---|---:|---:|---:|
| Daily Sales | 6.035 | 0.414 | 93.14% |
| Product Sales | 5.609 | 0.013 | 99.77% |
| Seller Sales | 5.862 | 0.012 | 99.80% |
| Cancelled Orders | 7.105 | 0.058 | 99.18% |
| Customer Payments | 4.236 | 0.010 | 99.76% |
| Daily Reviews | 5.319 | 0.086 | 98.38% |
| Repeat Customer Lookup | 5.442 | 0.015 | 99.72% |
| Full Sales Aggregation | 14.714 | 14.781 | -0.46% |

### Performance Summary

- 8 benchmarked queries.
- 80 measured query executions.
- 7 selective queries improved.
- Maximum execution time reduction: 99.80%.
- Additional index storage: approximately 12.11 MB.
- Total warehouse indexes after optimization: 25.

The full-table aggregation retained a sequential scan because
it required processing all sales records.

These results are local warm-cache benchmark measurements
from a MacBook Air M1. They are not general production
performance guarantees.

## Automated Testing

The project uses Pytest and standalone SQL validation scripts.

| Test Category | Test Cases |
|---|---:|
| Extraction | 21 |
| Transformation | 43 |
| Database Integration | 83 |
| Incremental Loading | 35 |
| **Total Implemented** | **182** |

Verified baseline test execution:

```text
147 passed in 6.60s
```

The additional incremental test suite brings the implemented
test count to 182. The complete combined result is pending
documented verification.

Additional validation:

- 49 standalone staging validation checks.
- 40 warehouse reconciliation checks.
- 8 standalone transaction tests.
- 22 full-refresh audit quality checks per successful run.

The database integration tests validate the loaded snapshot
and depend on the expected dataset, indexes, and audit history.

## Project Structure

```text
ecommerce_etl/
|
|-- data/
|   |-- raw/
|   |-- processed/
|
|-- src/
|   |-- database.py
|   |-- data_profiling.py
|   |-- extract.py
|   |-- transform.py
|   |-- load.py
|   |-- load_staging.py
|   |-- load_dimensions.py
|   |-- load_facts.py
|   |-- validate_key_mapping.py
|   |-- validate_warehouse.py
|   |-- test_copy_loading.py
|   |-- test_transactions.py
|   |-- full_refresh.py
|   |-- audit_logger.py
|   |-- optimize_database.py
|   |-- simulate_incremental.py
|   |-- incremental_load.py
|   |-- pipeline.py
|
|-- sql/
|   |-- create_tables.sql
|   |-- validate_staging.sql
|   |-- incremental_setup.sql
|   |-- analytics.sql
|
|-- tests/
|   |-- test_extract.py
|   |-- test_transform.py
|   |-- test_load.py
|   |-- test_incremental.py
|
|-- logs/
|-- .env.example
|-- .gitignore
|-- requirements.txt
|-- README.md
```

The pipeline.py and analytics.sql files are placeholders
for upcoming orchestration and business analytics work.

## Installation and Setup

### Prerequisites

- Python 3.11
- PostgreSQL 14 or compatible newer version
- PostgreSQL command-line tools
- Git
- Anaconda or a Python virtual environment

### 1. Clone Repository

```bash
git clone https://github.com/RawalPrince/ecommerce-etl-pipeline.git
cd ecommerce-etl-pipeline
```

### 2. Create Python Environment

```bash
conda create -n ecommerce_etl python=3.11 -y
conda activate ecommerce_etl
pip install -r requirements.txt
```

Installing psycopg2 from source may require PostgreSQL
development libraries and a compatible compiler.

### 3. Configure Environment Variables

```bash
cp .env.example .env
```

Update the .env file with your PostgreSQL configuration:

```env
DB_HOST=localhost
DB_PORT=5432
DB_NAME=ecommerce_dw
DB_USER=your_postgresql_username
DB_PASSWORD=your_postgresql_password
```

Never commit the actual .env file.

### 4. Create PostgreSQL Database

```bash
createdb ecommerce_dw
```

The PostgreSQL user must have permission to create schemas,
tables, indexes, and temporary tables.

### 5. Download Dataset

Download the original Olist dataset from Kaggle and extract
all nine CSV files into data/raw/.

### 6. Initialize Database Tables

```bash
psql -d ecommerce_dw -v ON_ERROR_STOP=1 -1 -f sql/create_tables.sql
```

Configure the PostgreSQL CLI connection to use the same
database and user as the Python environment configuration.

## Running the ETL Pipeline

### Verify Database Connection

```bash
python src/database.py
```

### Data Extraction

```bash
python src/extract.py
```

### Data Transformation

```bash
python src/transform.py
```

### Full-Refresh Loading with Audit Logging

```bash
python src/audit_logger.py
```

This command replaces the existing staging and warehouse
snapshot. Use a dedicated project database, not a production
database.

Run full-refresh loading before initializing the incremental
demonstration schema.

### Validate Staging Data

```bash
psql -d ecommerce_dw -f sql/validate_staging.sql
```

### Validate Warehouse Data

```bash
python src/validate_warehouse.py
```

### Run Transaction Tests

```bash
python src/test_transactions.py
```

### Demonstrate Full-Refresh Rollback

```bash
python src/audit_logger.py --fail-after truncate
```

### Optimize Database Performance

```bash
python src/optimize_database.py
```

### Run Baseline Automated Tests

```bash
python -m pytest tests/test_extract.py tests/test_transform.py tests/test_load.py -v
```

Run the successful audited load, intentional failure, and
index optimization commands before the database integration
tests because those tests depend on existing audit history
and benchmark indexes.

## Running Incremental Loading

### Initialize Incremental Schema

```bash
psql -d ecommerce_dw -v ON_ERROR_STOP=1 -1 -f sql/incremental_setup.sql
```

### Generate First Source Batch

```bash
python src/simulate_incremental.py --batch batch_001 --count 100
```

### Execute Incremental Pipeline

```bash
python src/incremental_load.py
```

### Verify No-Change Execution

```bash
python src/incremental_load.py
```

### Generate Second Source Batch

```bash
python src/simulate_incremental.py --batch batch_002 --count 10
```

### Test Failure Recovery

```bash
python src/incremental_load.py --fail-after customers
python src/incremental_load.py --fail-after watermark
python src/incremental_load.py
```

### Run Incremental Tests

```bash
python -m pytest tests/test_incremental.py -v
```

### Run Complete Test Suite

```bash
python -m pytest tests/ -v
```

The incremental schema references shared warehouse dimensions.
Do not rerun the full-refresh loader after initializing the
incremental schema without first planning a safe reset of
the incremental demonstration.

## Audit Logging

The project maintains persistent execution metadata in:

- audit.pipeline_runs
- audit.data_quality_logs
- audit.error_logs
- incremental.batch_metrics

Audit information includes:

- Pipeline execution status.
- Start and end timestamps.
- Extracted and loaded record counts.
- Data quality results.
- Error messages and stack traces.
- Incremental watermark boundaries.
- Inserted, updated, and unchanged event counts.

## Project Achievements

- Processed 1.55 million source records.
- Built a nine-table analytical data warehouse.
- Loaded over 2.12 million staging and warehouse records.
- Implemented five dimensions and four fact tables.
- Implemented PostgreSQL COPY bulk loading.
- Achieved an average full-refresh loading time of
  approximately 34.53 seconds before benchmark indexes.
- Verified 147 automated baseline tests.
- Implemented 35 additional incremental tests.
- Reduced execution time by 93% to 99.8% across seven
  selective benchmark queries.
- Demonstrated incremental loading, UPSERT, SCD Type 1,
  transactional watermarks, and failure recovery.

## Current Limitations

- The source dataset is historical and static.
- Incremental source events are simulated.
- Incremental loading currently covers customers and orders.
- The incremental demonstration uses row-by-row UPSERT.
- Late-arriving business events require additional handling.
- Delete events and SCD Type 2 are not implemented.
- Full orchestration and analytical reporting are in development.
- Performance results are based on local benchmarks.
- Some integration tests depend on a fixed dataset snapshot.


## Day 8 - Pipeline Orchestration and Monitoring

### Implemented Features

- Centralized Python pipeline orchestrator.
- Task dependency management.
- Full-refresh and incremental execution modes.
- PostgreSQL advisory locks.
- Concurrent orchestration prevention.
- Pipeline-level and task-level audit logging.
- Failure propagation and dependent task skipping.
- Stale orchestration recovery.
- Advanced data quality validation.
- Execution monitoring through CLI.

### Verified Performance

| Metric | Result |
|---|---:|
| Source records extracted | 1,550,922 |
| Warehouse records | 570,795 |
| Total staging and warehouse records | 2,121,717 |
| Full orchestration duration | 50.094 seconds |
| Extraction task | 1.935 seconds |
| Transformation task | 5.192 seconds |
| Loading task | 41.657 seconds |
| Validation task | 1.302 seconds |
| Incremental no-change execution | 1.299 seconds |
| Standalone validation | 1.017 seconds |
| Data quality checks per execution | 33 |
| Successful quality check executions | 99 |
| Successful orchestration runs | 3 |
| Intentional failed runs | 1 |
| Recovered stale test runs | 2 |
| Day 8 tests passed | 30 |
| Day 8 test duration | 2.11 seconds |
| Complete test suite passed | 240 |
| Complete test duration | 10.21 seconds |
| Database tables | 36 |

### Current Database Architecture

| Schema | Tables |
|---|---:|
| staging | 9 |
| warehouse | 9 |
| incremental | 12 |
| audit | 6 |
| Total | 36 |

### Orchestration Files

- src/pipeline.py
- src/pipeline_config.py
- src/pipeline_monitor.py
- src/quality_checks.py
- sql/orchestration_setup.sql
- tests/test_pipeline.py

### Running the Orchestrator

Apply the orchestration setup after completing the
previous database and reliability setup steps.

```bash
psql -d ecommerce_dw -v ON_ERROR_STOP=1 -1 -f sql/orchestration_setup.sql

python src/pipeline.py --mode full
python src/pipeline.py --mode incremental
python src/pipeline.py --mode validate
python src/pipeline.py --mode status
python src/pipeline.py --mode recover
```

### Failure Simulation

```bash
python src/pipeline.py --mode full --fail-task extract
```

The intentional failure returns a nonzero exit code.

### Testing

```bash
python -m pytest tests/test_pipeline.py -v
python -m pytest tests/ -v
```

### Engineering Limitations

- Advisory locks coordinate orchestrator executions,
  not direct execution of legacy scripts.
- Incremental benchmark represents a no-change batch.
- Post-load validation cannot roll back committed loads.
- Stale-run recovery updates orchestration audit records.
- Source changes are simulated.
- External scheduling and alerting are not implemented.
- Extraction and transformation perform redundant source reads.

All 240 automated tests passed on December 15, 2026.

## Development Roadmap

- [x] Day 1 - Environment and project setup
- [x] Day 2 - Data profiling and warehouse design
- [x] Day 3 - Data extraction
- [x] Day 4 - Data transformation
- [x] Day 5 - Database loading and optimization
- [x] Day 6 - Incremental loading and UPSERT
- [ ] Day 7 - Idempotency and late-arriving data
- [x] Day 8 - Pipeline orchestration and advanced validation
- [ ] Day 9 - Advanced SQL optimization and benchmarking
- [ ] Day 10 - Business analytics and final documentation

## Author

**Rawal Prince**

Computer Engineering | Data Engineering | Data Analytics

Technical Skills: Python, SQL, PostgreSQL, Pandas, Excel

GitHub: https://github.com/RawalPrince

## Acknowledgements

- Olist for publishing the Brazilian E-Commerce Public Dataset.
- PostgreSQL and the Python open-source community.

The original dataset remains subject to its applicable
dataset license and usage terms.

