Fabric Retail Analytics

![Microsoft Fabric](https://img.shields.io/badge/Microsoft_Fabric-Analytics-742774?logo=microsoft&logoColor=white) ![PySpark](https://img.shields.io/badge/Processing-PySpark-E25A1C?logo=apachespark&logoColor=white) ![Delta Lake](https://img.shields.io/badge/Storage-Delta_Lake-003366?logo=delta&logoColor=white) ![Power BI](https://img.shields.io/badge/Visualization-Power_BI-F2C811?logo=powerbi&logoColor=black) ![Python](https://img.shields.io/badge/Language-Python-3776AB?logo=python&logoColor=white) ![Tests](https://img.shields.io/badge/Tests-Pytest-0A9EDC?logo=pytest&logoColor=white)

An end-to-end Microsoft Fabric Retail Analytics project demonstrating large-scale synthetic retail data generation, distributed PySpark processing, Medallion Architecture, Delta Lake storage, data quality engineering, dimensional modeling, and Power BI reporting.

The project processes a synthetic retail dataset at approximately 10-million-record scale and organizes it into Bronze, Silver, and Gold analytical layers.

TL;DR
Business scenario: Build an analytical platform for retail sales, customers, products, stores, promotions, and time-based business analysis.
Data: Synthetic retail dataset, approximately 10 million records.
Platform: Microsoft Fabric Trial capacity.
Processing: Apache Spark / PySpark.
Storage: Delta Lake tables in a Fabric Lakehouse.
Architecture: Medallion Architecture (Bronze → Silver → Gold).
Data Quality: Primary-key validation, deduplication, foreign-key validation, and quarantine of rejected records.
Analytics: Dimensional Gold model with five dimensions and one sales fact table.
Visualization: Power BI semantic model and dashboard.
Testing: Pytest-based repository and notebook validation.
CI/CD: GitHub Actions automation planned; not yet configured.
Business scenario

Retail organizations need reliable analytical data to understand sales performance, customer behavior, product performance, store operations, promotions, and returns.

Raw transactional data is not immediately suitable for business intelligence. It can contain duplicate records, missing identifiers, invalid references, inconsistent values, and data-quality problems.

This project demonstrates how to transform generated retail data into a structured analytical model using Microsoft Fabric.

The solution is designed to:

Generate a large synthetic retail dataset.
Ingest source CSV files into a Fabric Lakehouse.
Preserve ingestion metadata and execution identifiers.
Apply data-quality validation and deduplication.
Isolate invalid records in a quarantine table.
Validate relationships between fact and dimension data.
Build analytical Delta tables.
Prepare a dimensional model for Power BI.
Provide a foundation for repeatable and testable data engineering workflows.
Architecture
mermaid
flowchart TD
    A["Synthetic Retail Data<br/>CSV Files"] --> B["Microsoft Fabric Lakehouse"]

    B --> C["BRONZE<br/>Raw Delta Tables"]
    C --> D["SILVER<br/>Data Quality Engineering"]
    D --> Q["DQ Quarantine"]
    D --> E["GOLD<br/>Dimensional Model"]

    E --> F["Gold Dimensions"]
    E --> G["Gold Sales Fact"]

    F --> H["Power BI Semantic Model"]
    G --> H

    H --> I["Power BI Dashboard"]

    C --> L["ETL Run Log"]
    D --> L
    E --> L

Technology stack
Technology	Purpose
Microsoft Fabric	Data engineering and analytics platform
Fabric Lakehouse	Central analytical storage
Apache Spark	Distributed data processing
PySpark	Data transformations and validation
Delta Lake	Transactional analytical tables
Python	Pipeline implementation and testing
Pytest	Automated repository and notebook tests
Power BI	Semantic modeling and visualization
GitHub	Source control and project documentation
Medallion Architecture
1. Bronze – Raw data ingestion

Notebook: 01_bronze_ingest.Notebook

The Bronze layer ingests generated retail CSV files into Delta Lake tables.

Source entities:

Stores
Products
Promotions
Customers
Dates
Sales

Implemented capabilities:

CSV ingestion using Spark.
Explicit schema for the sales dataset.
Schema inference for reference datasets.
UTC ingestion timestamp.
Unique ingestion run identifier.
Delta Lake table creation.
Ingestion row-count reporting.
ETL execution logging.

Each ingested table receives two metadata columns:

_ingested_at_utc
_ingestion_run_id

Target tables:

text
bronze_stores
bronze_products
bronze_promotions
bronze_customers
bronze_dates
bronze_sales


The current implementation uses overwrite-based ingestion, making Bronze a full-refresh process rather than an incremental ingestion pipeline.

2. Silver – Data Quality Engineering

Notebook: 02_silver_dq.Notebook

The Silver layer validates and cleans ingested data before analytical modeling.

Implemented data-quality controls:

Primary-key validation

Detects NULL primary keys.
Separates invalid records from valid records.

Deduplication

Uses Spark Window functions.
Applies row_number() partitioned by configured primary keys.
Retains one record per primary key.

Foreign-key validation

Sales records are checked against:

Date dimension.
Product dimension.
Customer dimension.
Store dimension.
Promotion dimension.

Data quarantine

Invalid records are written to:

text
dq_quarantine


Quarantine metadata includes:

Processing layer.
Source table.
Validation rule.
Run identifier.
UTC recording timestamp.
Original record serialized as JSON.

Silver tables:

text
silver_stores
silver_products
silver_promotions
silver_customers
silver_dates
silver_sales


This separation makes rejected data available for investigation instead of silently discarding it.

3. Gold – Analytical data model

Notebook: 03_gold_model.Notebook

The Gold layer prepares analytical tables for downstream reporting.

Dimension tables

Table	Description
gold_dim_store	Store attributes
gold_dim_product	Product attributes
gold_dim_promotion	Promotion attributes
gold_dim_customer	Customer attributes
gold_dim_date	Calendar attributes

Fact table

gold_fact_sales

The sales fact is derived from silver_sales and includes:

Sales identifiers.
Product, customer, store, promotion, and date identifiers.
Quantity.
Financial measures.
Return indicator.
Promotion indicator.
Absolute net amount.
Gold build timestamp.

The notebook checks that sales_id is unique before writing the fact table.

The resulting model is designed to support dimensional reporting and Power BI analytics.

Data quality and governance

The project implements several data-quality mechanisms:

Control	Implementation
Missing primary keys	NULL detection
Duplicate records	Window-based deduplication
Referential integrity	Foreign-key validation
Invalid records	Delta quarantine table
Execution tracking	Unique run identifiers
Processing timestamps	UTC metadata
Gold fact grain	Distinct sales_id validation

Data-quality validation is performed during the Silver transformation stage, before analytical data is published to Gold.

ETL execution monitoring

The pipeline maintains an ETL execution log:

text
etl_run_log


The current logging structure contains:

table_name
row_count
source_path
run_id
layer
recorded_at_utc

This provides a basic record of processed tables, row counts, execution identifiers, and processing layers.

Power BI analytics

The project includes a completed Power BI dashboard backed by the Gold analytical layer.

The intended analytical model supports:

Sales performance analysis.
Product performance.
Customer analysis.
Store comparisons.
Promotion analysis.
Calendar-based reporting.
Returns analysis.

The Power BI dashboard is part of the completed project scope.

Detailed KPI definitions, DAX measures, semantic relationships, and dashboard screenshots will be documented alongside the corresponding model definitions.

Testing and code quality

The repository includes Pytest-based tests for notebook and repository validation.

Current notebook tests cover:

Presence of the three expected Fabric notebooks.
Fabric notebook source prologue.
Python syntax validation using ast.parse().
Detection of selected forbidden code patterns.

Test command:

bash
pytest -v


The existing tests provide structural validation. They do not execute Spark transformations or validate actual Fabric table contents.

Additional data-quality, transformation, and analytical-model tests are planned.

CI/CD

GitHub is used for project source control.

Current status:

Source code maintained in GitHub.
Pytest tests available locally.
GitHub Actions CI not yet configured.
Automated deployment to Fabric not yet configured.

A future CI workflow will automate:

Python environment setup.
Dependency installation.
Pytest execution.
Linting and formatting checks.
Repository hygiene validation.

Fabric execution and deployment validation will remain separate from local CI unless an appropriate authenticated integration is configured.

Repository structure
text
14_fabric-retail-analytics/
│
├── 01_bronze_ingest.Notebook/
│   └── notebook-content.py
│
├── 02_silver_dq.Notebook/
│   └── notebook-content.py
│
├── 03_gold_model.Notebook/
│   └── notebook-content.py
│
├── 03_nb_report_builder.Notebook/
│
├── Retail Analytics.SemanticModel/
│
├── Retail Analytics Dashboard.Report/
│
├── src/
│   └── retail_analytics/
│
├── tests/
│   ├── __init__.py
│   ├── test_notebooks.py
│   └── test_repo_hygiene.py
│
└── README.md


The structure above describes the principal project components; additional repository files may be present.

Known limitations and future improvements

The following improvements have been identified during the implementation review:

Replace schema inference with explicit schemas for all source datasets.
Improve deterministic duplicate resolution.
Correct the Silver NULL-key filtering implementation.
Improve quarantine initialization and error handling.
Add business-rule validation for sales measures.
Ensure Silver execution logs reflect final post-validation row counts.
Validate Gold dimension key uniqueness and fact-to-dimension relationships.
Review return-value conventions and financial calculations.
Extend execution logging to all Gold tables.
Introduce automated CI with GitHub Actions.
Expand Pytest coverage for transformation contracts and data quality.
Document semantic-model relationships and DAX measures.

These improvements are not represented as completed functionality until implemented and validated.

Skills demonstrated
Microsoft Fabric data engineering.
Apache Spark and PySpark.
Medallion Architecture.
Delta Lake.
Large-scale synthetic data processing.
Data-quality engineering.
Deduplication and referential-integrity validation.
Data quarantine design.
Dimensional data modeling.
Power BI analytics.
Python and Pytest.
GitHub source control.
ETL observability and execution metadata.
Project status

Completed: Core Bronze, Silver, Gold, and Power BI dashboard implementation.

In progress: Technical hardening, extended automated testing, CI/CD automation, and documentation improvements.

License

This project is licensed under the MIT License.

See the LICENSE file for the full license text.
