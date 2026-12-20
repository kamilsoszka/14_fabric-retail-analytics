# Fabric Retail Analytics

[![CI](https://github.com/kamilsoszka/14_fabric-retail-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/kamilsoszka/14_fabric-retail-analytics/actions/workflows/ci.yml)
![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-Lakehouse%20%7C%20Direct%20Lake-742774?logo=microsoft&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-Medallion%20Delta-E25A1C?logo=apachespark&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-PBIR-F2C811?logo=powerbi&logoColor=black)
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

An end-to-end Microsoft Fabric project on a synthetic retail dataset (~10 million sales rows): a PySpark Medallion
Lakehouse (Bronze → Silver → Gold) with a data-quality quarantine, a Direct Lake star-schema semantic model with
20 DAX measures, and a 3-page Power BI report that is generated as code (PBIR) from a notebook.

The Bronze, Silver and Gold notebooks are **executed in CI** on a local Spark session against a small dataset with
injected defects (NULL keys, duplicates, orphan foreign keys), together with a contract test that checks the semantic
model against the pipeline and the report.

![Retail Analytics — Executive Overview](docs/images/page-1-executive-overview.png)

> [!NOTE]
> All data is synthetic. The CSV files are generated outside this repository (the generator is not included); the
> [input contract](#input-contract) below describes exactly what the pipeline expects.

## What the report shows

The three report pages are built to answer four concrete business questions (all numbers come from synthetic data —
replace the CSVs with your own and the whole pipeline + report re-runs unchanged):

1. **Which product categories drive revenue vs. returns?** — *Products & Promotions* page compares category sales
   with return rate, so a high-revenue category that is also a high-return category is immediately visible.
2. **Where do promotions actually lift sales?** — promo vs. non-promo sales (`Promo Sales`, `has_promo`) split by
   promotion type shows whether discounts are attached to the orders they are meant to grow.
3. **Which stores outperform their peer group?** — `Store Rank by Sales` and `Average Sales per Store` rank stores
   on the same axis, independent of store count.
4. **Is the channel mix concentrated or diversified?** — the channel share visual on the Executive Overview exposes
   single-channel dependency before it becomes a single-point-of-failure.

---

## Architecture

```mermaid
flowchart LR
    CSV["Synthetic CSV files<br/>Files/raw (6 files)"] --> B["01_bronze_ingest<br/>6 bronze_* Delta tables"]
    B --> S["02_silver_dq<br/>null keys, duplicates, FK checks"]
    S --> Q[("dq_quarantine")]
    S --> G["03_gold_model<br/>5 dimensions + gold_fact_sales"]
    B -.-> L[("etl_run_log")]
    S -.-> L
    G -.-> L
    G --> M["Retail Analytics<br/>Direct Lake semantic model"]
    M --> R["Retail Analytics Dashboard<br/>3-page PBIR report"]
    N["03_nb_report_builder<br/>Fabric REST API"] -.-> R
Layer	Notebook	Output tables	What it does
Bronze	01_bronze_ingest	bronze_stores, bronze_products, bronze_promotions, bronze_customers, bronze_dates, bronze_sales	Reads the CSVs, adds _ingested_at_utc and _ingestion_run_id, validates key columns, writes Delta (full refresh)
Silver	02_silver_dq	silver_* (6 tables), dq_quarantine	Quarantines NULL keys, duplicates and orphan foreign keys; publishes only valid rows
Gold	03_gold_model	gold_dim_store, gold_dim_product, gold_dim_promotion, gold_dim_customer, gold_dim_date, gold_fact_sales	Checks key uniqueness, derives is_return_flag, has_promo, net_amount_abs, publishes the star schema
Monitoring	all three	etl_run_log	One row per table and run: row count, source, run id, layer, UTC timestamp
Data quality
Rule	Where	Behaviour
Key columns exist and are integers	Bronze	The run stops with a clear error (schema inference is used for dimensions)
Explicit schema for sales.csv	Bronze	22 typed columns, malformed values are read as NULL and caught downstream
NULL primary key	Silver	Row goes to dq_quarantine (null_pk); no other row is touched
Duplicate primary key	Silver	Newest ingestion wins, ties are broken by a row hash; the rest goes to quarantine (duplicate_pk)
Orphan foreign key	Silver	date_key, product_id, customer_id, store_id, promo_id must exist in the silver dimension; otherwise quarantine (fk_<column>_missing)
Key uniqueness of every dimension and sales_id in the fact	Gold	The run stops before the table is published
Quarantined rows keep the layer, source table, rule, run id, UTC timestamp and the original row as JSON, so rejected
data can be investigated instead of silently disappearing. etl_run_log stores the final (post-validation) row
counts.

Semantic model — Retail Analytics
Direct Lake over the Gold tables, star schema, 5 active many-to-one relationships from gold_fact_sales:

Dimension	Relationship column
gold_dim_date	date_key
gold_dim_product	product_id
gold_dim_customer	customer_id
gold_dim_store	store_id
gold_dim_promotion	promo_id
All 20 measures live in the _Measures table (definitions in
Retail Analytics.SemanticModel/definition/tables/_Measures.tmdl).
A DAX Studio-ready export (all measures + ready-to-run EVALUATE queries for the report KPIs) is committed at
docs/dax/retail_analytics.dax.


Folder	Measures
01_Core	Total Sales, Total Quantity, Gross Revenue, Total Discount, Total Tax, Total Shipping Cost, Total Orders
02_Operational	Average Order Value, Average Quantity per Order
03_Returns	Returned Orders, Return Rate
04_Promotions	Promo Sales
05_Customers	Active Customers, Active Stores, Average Sales per Store
06_Time_Intelligence	Sales MTD, Sales YTD, Sales Previous Month, Sales MoM Change %
07_Rankings	Store Rank by Sales
Power BI report — Retail Analytics Dashboard
Three pages with page navigation, a Reset Filters button, synced slicers and a custom theme. The report is stored as
PBIR and produced by 03_nb_report_builder through the Fabric REST API (deterministic visual ids, re-runnable).

Page	Content	Screenshot
Executive Overview	KPI cards, quarterly sales vs average order value, top categories and stores, channel share, monthly seasonality	docs/images/page-1-executive-overview.png
Products & Promotions	Top brands, category sales vs return rate, promotion types, product leaderboard	docs/images/page-2-products-promotions.png
Stores & Customers	Top store cities, sales by day of week, loyalty tiers, orders by store type, customer leaderboard	docs/images/page-3-stores-customers.png
Report screenshots



Model view:


Testing & CI
GitHub Actions (.github/workflows/ci.yml) runs on every push and pull request:

Lint: ruff check and ruff format --check.

Tests (38 total, 36 run locally without a report folder):

Suite	Tests	What it proves
test_pipeline_local.py	12	Runs the real Bronze, Silver and Gold notebook code on local Spark with injected defects: quarantine counts per rule, final row counts in etl_run_log, Gold flags, key-contract failure
test_semantic_model_contract.py	13 (2 skipped when report folder is absent)	TMDL tables match the expected set, model references every table, __PBI_TimeIntelligenceEnabled = 0, discourageImplicitMeasures, fact columns exist, FK columns are hidden and not summarized, every measure references an existing column and has a format string, report visuals reference existing model fields
test_notebooks.py	10	Notebook structure, syntax, no secrets
test_repo_hygiene.py	3	Required files, no .pbix or cache artifacts
bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev,spark]"          # Java 17 or newer is required for PySpark
ruff check . && ruff format --check .
pytest -q
Locally, Delta is replaced by Parquet (no extra JARs needed), so the tests verify the transformation logic, not Delta
specifics. Running the notebooks inside Fabric is a manual step.

Data Source & Provenance
Source: synthetic retail CSVs (stores, products, promotions, customers, dates, sales), ~10M rows
total at production scale.

Generator: not included in this repository; the files were produced outside Git and uploaded to
Files/raw in the Lakehouse.

Contract: the exact schema the pipeline expects is documented below; sales.csv has an explicit 22-column
schema (SALES_SCHEMA in 01_bronze_ingest), the dimension files rely on schema inference with key-column checks.

Synthetic disclosure: every metric in the report is derived from synthetic data and is not a real business
result.

Input contract
File	Key column	Notes
stores.csv	store_id	schema inferred
products.csv	product_id	schema inferred
promotions.csv	promo_id	promo_id = 0 means "sale without a promotion"
customers.csv	customer_id	schema inferred
dates.csv	date_key	yyyymmdd integer
sales.csv	sales_id	explicit 22-column schema (see SALES_SCHEMA in 01_bronze_ingest)
Run it in Fabric
Create a workspace and connect it to this repository (Git integration → Update all).

Upload the six CSV files to Files/raw in lh_retail_analytics (see the input contract above).

Run the notebooks in order: 01_bronze_ingest → 02_silver_dq → 03_gold_model.

Refresh the Retail Analytics semantic model.

Open 03_nb_report_builder, check SEMANTIC_MODEL_NAME and REPORT_NAME in section 1 and run it; open the report.

Known limitations
Manual orchestration: the notebooks are run one after another by hand; there is no Fabric Data Pipeline item.

Dimension schemas are inferred: only the key columns are validated; sales.csv has an explicit schema.

Bronze is a full refresh, not an incremental load.

No business-rule validation of amounts (for example sign conventions of returns); Silver validates keys and
foreign keys only.

Raw fact columns remain visible: summarizeBy: none is set on the fact FK columns, but raw numeric fact columns
are still exposed to report authors.

Fabric itself is not exercised by CI: pipeline execution, Direct Lake refresh and report deployment are manual.

The data generator is not part of the repository.

Report contract tests skip when the .Report folder is absent from the working copy.

Repository structure
text
├── .github/workflows/ci.yml                  # Ruff + pytest (Spark, Java 17)
├── 01_bronze_ingest.Notebook/                # CSV -> bronze_* Delta tables
├── 02_silver_dq.Notebook/                    # data quality, quarantine
├── 03_gold_model.Notebook/                   # star schema
├── 03_nb_report_builder.Notebook/            # PBIR report generation via Fabric REST API
├── Retail Analytics.SemanticModel/           # Direct Lake TMDL model (20 measures)
├── Retail Analytics Dashboard.Report/        # 3-page PBIR report
├── lh_retail_analytics.Lakehouse/            # Lakehouse definition
├── src/retail_analytics/                     # package metadata
├── tests/                                    # 38 tests (pipeline, model contract, notebooks, hygiene)
├── docs/images/                              # report and model screenshots
├── docs/dax/retail_analytics.dax             # DAX Studio export (measures + KPI queries)

├── pyproject.toml
├── SECURITY.md
└── LICENSE
License
This project is licensed under the MIT License — see LICENSE.

### Report screenshots

![Executive Overview](docs/images/page-1-executive-overview.png)

![Products & Promotions](docs/images/page-2-products-promotions.png)

![Stores & Customers](docs/images/page-3-stores-customers.png)

![Semantic model relationships](docs/images/semantic-model-relationships.png)

![DAX Studio export](docs/images/dax_studio.png)
