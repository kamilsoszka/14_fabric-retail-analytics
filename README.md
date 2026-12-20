# Fabric Retail Analytics

[![CI](https://github.com/kamilsoszka/14_fabric-retail-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/kamilsoszka/14_fabric-retail-analytics/actions/workflows/ci.yml)
![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-Lakehouse%20%7C%20Direct%20Lake-742774?logo=microsoft&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-Medallion%20Delta-E25A1C?logo=apachespark&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-PBIR-F2C811?logo=powerbi&logoColor=black)
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

An end-to-end Microsoft Fabric project on a synthetic retail dataset (~10 million sales rows): a PySpark Medallion
Lakehouse (Bronze → Silver → Gold) with a data-quality quarantine, a Direct Lake star-schema semantic model with
20 DAX measures, an end-to-end Fabric Data Pipeline, and a 3-page Power BI report generated as code (PBIR) from a
notebook.

The Bronze, Silver and Gold notebooks are **executed in CI** on a local Spark session against a small dataset with
injected defects (NULL keys, duplicates, orphan foreign keys), together with contract tests for the semantic model,
report visuals, and the synthetic data generator.

![Retail Analytics — Executive Overview](docs/images/page-1-executive-overview.png)

> [!NOTE]
> All data is synthetic. Use [`scripts/generate_retail_data.py`](scripts/generate_retail_data.py) to reproduce the six
> CSV files (~10M sales rows by default, or pass `--sales-rows` for smaller runs) matching the
> [input contract](#input-contract) below.

---

## What the report shows

The three report pages are built around four business questions (all numbers come from synthetic data):

1. **Which product categories drive revenue — and returns?** The *Products & Promotions* page puts category sales next
   to the category return rate, so a high-revenue category with a high return rate is easy to spot.
2. **How much revenue is promotion-driven?** `Promo Sales` and the *Sales by Promotion Type* chart show how much of the
   revenue is attached to promotions and which promotion types carry it.
3. **Which stores and cities lead?** *Top 5 Stores by Sales* (Executive Overview) and *Top 5 Store Cities by Sales*
   (Stores & Customers) rank locations; `Average Sales per Store` normalises for the number of stores.
4. **Is the channel mix concentrated?** *Sales Share by Channel* shows how dependent revenue is on a single channel.

---

## Architecture

```mermaid
flowchart LR
    GEN["scripts/generate_retail_data.py<br/>Python stdlib generator"] --> CSV["Synthetic CSV files<br/>Files/raw (6 files)"]
    CSV --> B["01_bronze_ingest<br/>6 bronze_* Delta tables"]
    B --> S["02_silver_dq<br/>null keys, duplicates, FK checks"]
    S --> Q[("dq_quarantine")]
    S --> G["03_gold_model<br/>5 dimensions + gold_fact_sales"]
    B -.-> L[("etl_run_log")]
    S -.-> L
    G -.-> L
    G --> M["Retail Analytics<br/>Direct Lake semantic model<br/>(refreshed by Data Pipeline)"]
    M --> R["Retail Analytics Dashboard<br/>3-page PBIR report"]
    N["03_nb_report_builder<br/>Fabric REST API"] -.-> R
```

| Layer | Item | Output tables | What it does |
|---|---|---|---|
| Orchestration | Fabric Data Pipeline | — | Chains `01_bronze_ingest` → `02_silver_dq` → `03_gold_model` → Direct Lake semantic model refresh |
| Bronze | `01_bronze_ingest` | `bronze_stores`, `bronze_products`, `bronze_promotions`, `bronze_customers`, `bronze_dates`, `bronze_sales` | Reads the CSVs, adds `_ingested_at_utc` and `_ingestion_run_id`, validates key columns, writes Delta (full refresh) |
| Silver | `02_silver_dq` | `silver_*` (6 tables), `dq_quarantine` | Quarantines NULL keys, duplicates and orphan foreign keys; publishes only valid rows |
| Gold | `03_gold_model` | `gold_dim_store`, `gold_dim_product`, `gold_dim_promotion`, `gold_dim_customer`, `gold_dim_date`, `gold_fact_sales` | Checks key uniqueness, derives `is_return_flag`, `has_promo`, `net_amount_abs`, publishes the star schema |
| Monitoring | all three notebooks | `etl_run_log` | One row per table and run: row count, source, run id, layer, UTC timestamp |

![Fabric Data Pipeline run](docs/images/data-pipeline.png)

---

## Data quality

| Rule | Where | Behaviour |
|---|---|---|
| Key columns exist and are integers | Bronze | The run stops with a clear error (schema inference is used for dimensions) |
| Explicit schema for `sales.csv` | Bronze | 22 typed columns, malformed values are read as NULL and caught downstream |
| NULL primary key | Silver | Row goes to `dq_quarantine` (`null_pk`); no other row is touched |
| Duplicate primary key | Silver | Newest ingestion wins, ties are broken by a row hash; the rest goes to quarantine (`duplicate_pk`) |
| Orphan foreign key | Silver | `date_key`, `product_id`, `customer_id`, `store_id`, `promo_id` must exist in the silver dimension; otherwise quarantine (`fk_<column>_missing`) |
| Key uniqueness of every dimension and `sales_id` in the fact | Gold | The run stops before the table is published |

Quarantined rows keep the layer, source table, rule, run id, UTC timestamp and the original row as JSON, so rejected
data can be investigated instead of silently disappearing. `etl_run_log` stores the **final** (post-validation) row
counts.

---

## Semantic model — `Retail Analytics`

Direct Lake over the Gold tables, star schema, 5 active many-to-one relationships from `gold_fact_sales`:

| Dimension | Relationship column |
|---|---|
| `gold_dim_date` | `date_key` |
| `gold_dim_product` | `product_id` |
| `gold_dim_customer` | `customer_id` |
| `gold_dim_store` | `store_id` |
| `gold_dim_promotion` | `promo_id` |

Model hardening: `discourageImplicitMeasures` is enabled at model level, Auto Date/Time is disabled, and all keys and
raw numeric columns on `gold_fact_sales` are hidden with `summarizeBy: none`, leaving only descriptive attributes
(`channel`, `payment_method`, `return_reason`, `is_return_flag`, `has_promo`) and the 20 governed measures in
`_Measures` (definitions in [`_Measures.tmdl`](Retail%20Analytics.SemanticModel/definition/tables/_Measures.tmdl)).

![Semantic model — relationships](docs/images/semantic-model-relationships.png)

| Folder | Measures |
|---|---|
| 01_Core | Total Sales, Total Quantity, Gross Revenue, Total Discount, Total Tax, Total Shipping Cost, Total Orders |
| 02_Operational | Average Order Value, Average Quantity per Order |
| 03_Returns | Returned Orders, Return Rate |
| 04_Promotions | Promo Sales |
| 05_Customers | Active Customers, Active Stores, Average Sales per Store |
| 06_Time_Intelligence | Sales MTD, Sales YTD, Sales Previous Month, Sales MoM Change % |
| 07_Rankings | Store Rank by Sales |

### Measure definitions & accounting conventions

- **`Gross Revenue`** (`SUM(gross_value)`): pre-discount, pre-tax item value (`qty * unit_price`), net of returns.
- **`Total Sales`** (`SUM(net_amount)`): **tax-inclusive** net sales after discounts and returns, excluding shipping
  (`net_amount ≈ gross_value - discount_amount + tax_amount`). Because effective tax (~20%, `$324.6M`) exceeds
  discounts (`$47.2M`), `Total Sales` (`$1.91B`) is higher than `Gross Revenue` (`$1.64B`).
- **Returns:** stored as negative amounts in `net_amount` (already netted out of `Total Sales`); `net_amount_abs` holds
  the absolute magnitude where unsigned volume comparisons are needed.

### DAX export

[`docs/dax/retail_analytics.dax`](docs/dax/retail_analytics.dax) contains all measures plus ready-to-run `EVALUATE`
queries for the report KPIs. Open it in DAX Studio connected to the `Retail Analytics` model.

![DAX Studio](docs/images/dax_studio.png)

---

## Power BI report — `Retail Analytics Dashboard`

Three pages with page navigation, a *Reset Filters* button, synced slicers and a custom theme. The report is stored as
PBIR and produced by `03_nb_report_builder` through the Fabric REST API (deterministic visual ids, re-runnable).

### Executive Overview

KPI cards, quarterly sales vs average order value, top categories and stores, channel share, monthly seasonality.

![Executive Overview](docs/images/page-1-executive-overview.png)

### Products & Promotions

Top brands, category sales vs return rate, promotion types, product leaderboard.

![Products & Promotions](docs/images/page-2-products-promotions.png)

### Stores & Customers

Top store cities, sales by day of week, loyalty tiers, orders by store type, customer leaderboard.

![Stores & Customers](docs/images/page-3-stores-customers.png)

---

## Testing & CI

GitHub Actions (`.github/workflows/ci.yml`) runs on every push and pull request:

1. **Lint:** `ruff check` and `ruff format --check`.
2. **Tests (45):**

| Suite | Tests | What it proves |
|---|---:|---|
| `test_pipeline_local.py` | 12 | Runs the real Bronze, Silver and Gold notebook code on local Spark with injected defects: quarantine counts per rule, final row counts in `etl_run_log`, Gold flags, key-contract failures, re-runnability |
| `test_semantic_model_contract.py` | 14 | Expected tables and relationships, Auto Date/Time off, `discourageImplicitMeasures` set as a model property, fact keys and raw numeric columns hidden and `summarizeBy: none`, every measure has a format string and references existing columns, report visuals only use fields that exist in the model (the report checks are skipped when the `.Report` folder is absent) |
| `test_notebooks.py` | 14 | Notebook structure, syntax, no secrets |
| `test_repo_hygiene.py` | 3 | Required files, no `.pbix` or cache artifacts |
| `test_data_generator.py` | 2 | Reproducibility (`--seed`), exact 6-file CSV column contract matching TMDL and `SALES_SCHEMA`, unique PKs, `promo_id = 0` present, and 100% FK referential integrity |

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev,spark]"          # Java 17 or newer is required for PySpark
ruff check . && ruff format --check .
pytest -q
```

> Locally, Delta is replaced by Parquet (no extra JARs needed), so the tests verify the transformation logic, not Delta
> specifics. Running the Fabric Data Pipeline and notebooks inside Fabric is a manual step.

---

## Data source & provenance

- **Source:** synthetic retail CSVs (stores, products, promotions, customers, dates, sales), ~10M sales rows at
  production scale.
- **Generator:** [`scripts/generate_retail_data.py`](scripts/generate_retail_data.py) (zero external dependencies; Python
  standard library only). Run `python scripts/generate_retail_data.py --output-dir ./data/raw` for the full 10M-row
  dataset, or pass `--sales-rows 10000` for quick experiments.
- **Synthetic disclosure:** every metric in the report is derived from synthetic data and is not a real business
  result.

### Input contract

| File | Key column | Notes |
|---|---|---|
| `stores.csv` | `store_id` | 17 columns; schema inferred |
| `products.csv` | `product_id` | 24 columns; schema inferred |
| `promotions.csv` | `promo_id` | 17 columns; `promo_id = 0` means "sale without a promotion" |
| `customers.csv` | `customer_id` | 23 columns; schema inferred |
| `dates.csv` | `date_key` | 17 columns; `yyyymmdd` integer |
| `sales.csv` | `sales_id` | explicit 22-column schema (see `SALES_SCHEMA` in `01_bronze_ingest`) |

---

## Run it in Fabric

1. Create a workspace and connect it to this repository (**Git integration → Update all**).
2. Generate the six CSV files (`python scripts/generate_retail_data.py`) and upload them to `Files/raw` in
   `lh_retail_analytics` (see the input contract above).
3. Run the Fabric Data Pipeline (executes `01_bronze_ingest` → `02_silver_dq` → `03_gold_model` and refreshes the
   `Retail Analytics` Direct Lake semantic model), or run those three notebooks manually in order and refresh the model.
4. Open `03_nb_report_builder`, check `SEMANTIC_MODEL_NAME` and `REPORT_NAME` in section 1 and run it; open the report.

---

## Known limitations

- **Dimension schemas are inferred:** only the key columns are validated; `sales.csv` has an explicit schema.
- **Bronze is a full refresh,** not an incremental load.
- **No business-rule validation of amounts** (for example sign conventions of returns); Silver validates keys and
  foreign keys only.
- **Fabric itself is not exercised by CI:** Data Pipeline execution, Direct Lake refresh and report deployment run in
  Fabric rather than GitHub Actions.

---

## Repository structure

```text
├── .github/workflows/ci.yml                  # Ruff + pytest (Spark, Java 17)
├── 01_bronze_ingest.Notebook/                # CSV -> bronze_* Delta tables
├── 02_silver_dq.Notebook/                    # data quality, quarantine
├── 03_gold_model.Notebook/                   # star schema
├── 03_nb_report_builder.Notebook/            # PBIR report generation via Fabric REST API
├── Retail Analytics.SemanticModel/           # Direct Lake TMDL model (20 measures)
├── Retail Analytics Dashboard.Report/        # 3-page PBIR report
├── lh_retail_analytics.Lakehouse/            # Lakehouse definition
├── scripts/
│   └── generate_retail_data.py               # Reproducible stdlib CSV data generator (~10M rows)
├── docs/
│   ├── dax/retail_analytics.dax              # DAX Studio export (measures + KPI queries)
│   └── images/                               # pipeline, report, model and DAX Studio screenshots
├── src/retail_analytics/                     # package metadata
├── tests/                                    # 45 tests (pipeline, model contract, generator, notebooks, hygiene)
├── pyproject.toml
├── SECURITY.md
└── LICENSE
```

---

## License

This project is licensed under the MIT License — see [LICENSE](LICENSE).
