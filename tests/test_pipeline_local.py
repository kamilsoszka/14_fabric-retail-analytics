"""Integration tests that execute the real Bronze/Silver/Gold notebook code
on a local Spark session with a small synthetic dataset and injected defects.

Delta is replaced by Parquet locally (no extra JARs needed); the transformation
logic, the DQ rules, the quarantine and the ETL log are what these tests cover.
"""

import os
import sys
import tempfile
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent


def _read_notebook_source(path: Path) -> str:
    """Notebook content is pure Python with metadata blocks as comments.
    Swap Delta for Parquet so no delta-spark jars are required locally."""
    src = path.read_text(encoding="utf-8")
    src = src.replace('.format("delta")', '.format("parquet")')
    return src


def _make_spark_session(warehouse_dir: Path, derby_dir: Path):
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    from pyspark.sql import SparkSession

    java_opts = " ".join(
        [
            "--add-opens=java.base/java.lang=ALL-UNNAMED",
            "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
            "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
            "--add-opens=java.base/java.io=ALL-UNNAMED",
            "--add-opens=java.base/java.net=ALL-UNNAMED",
            "--add-opens=java.base/java.nio=ALL-UNNAMED",
            "--add-opens=java.base/java.util=ALL-UNNAMED",
            "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
            "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
            "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
            "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
            "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
            "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
            f"-Dderby.system.home={derby_dir}",
        ]
    )
    return (
        SparkSession.builder.master("local[2]")
        .appName("retail-analytics-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(warehouse_dir))
        .config("spark.driver.extraJavaOptions", java_opts)
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def _write_csv(path: Path, header: str, rows: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(header + "\n" + "\n".join(rows) + "\n", encoding="utf-8")


def _seed_raw_files(raw_dir: Path) -> None:
    """Write the six synthetic CSVs.

    Six rows in sales.csv with injected defects:
      1 - valid, is_return=0, promo_id=5
      2 - valid, is_return=1, promo_id=0 (return)
      3 - NULL sales_id            -> null_pk quarantine
      4 - duplicate sales_id=1     -> duplicate_pk quarantine
      5 - sales_id=3, product_id=999 -> fk_product_id_missing quarantine
      6 - valid, sales_id=4
    """
    _write_csv(
        raw_dir / "stores.csv",
        "store_id,store_name,store_city,store_type",
        [
            "1,Store A,Warsaw,Flagship",
            "2,Store B,Krakow,Standard",
            "3,Store C,Gdansk,Standard",
        ],
    )
    _write_csv(
        raw_dir / "products.csv",
        "product_id,product_name,category,brand",
        ["10,Widget,Electronics,Acme", "20,Gadget,Home,Beta"],
    )
    _write_csv(
        raw_dir / "promotions.csv",
        "promo_id,promo_type",
        ["0,No Promo", "5,Discount"],
    )
    _write_csv(
        raw_dir / "customers.csv",
        "customer_id,customer_name,loyalty_tier",
        ["100,Alice,Gold", "200,Bob,Silver"],
    )
    _write_csv(
        raw_dir / "dates.csv",
        "date_key,year,quarter,month",
        ["20240115,2024,1,1"],
    )

    sales_header = (
        "sales_id,date_key,product_id,customer_id,store_id,promo_id,qty,unit_price,"
        "tax_rate,net_amount,payment_method,channel,gross_value,discount_amount,tax_amount,"
        "ship_cost,is_return,ship_weight,discount_applied,return_reason,delivery_days,hour"
    )

    def row(
        sales_id,
        date_key,
        product_id,
        customer_id,
        store_id,
        promo_id,
        qty,
        unit_price,
        tax_rate,
        net_amount,
        is_return,
        gross_value=None,
        discount_amount=0.0,
        tax_amount=0.0,
        ship_cost=0.0,
        payment_method="Card",
        channel="Online",
        ship_weight=1.0,
        discount_applied=0,
        return_reason="",
        delivery_days=3,
        hour=10,
    ):
        gross_value = unit_price * qty if gross_value is None else gross_value
        return ",".join(
            str(x)
            for x in [
                sales_id,
                date_key,
                product_id,
                customer_id,
                store_id,
                promo_id,
                qty,
                unit_price,
                tax_rate,
                net_amount,
                payment_method,
                channel,
                gross_value,
                discount_amount,
                tax_amount,
                ship_cost,
                is_return,
                ship_weight,
                discount_applied,
                return_reason,
                delivery_days,
                hour,
            ]
        )

    rows = [
        row(1, 20240115, 10, 100, 1, 5, 2, 10.0, 0.2, 24.0, 0),
        row(2, 20240115, 20, 200, 2, 0, 1, 50.0, 0.2, -60.0, 1, return_reason="damaged"),
        row("", 20240115, 10, 100, 1, 5, 1, 10.0, 0.2, 12.0, 0),
        row(1, 20240115, 10, 100, 1, 5, 2, 10.0, 0.2, 24.0, 0),
        row(3, 20240115, 999, 100, 1, 0, 1, 10.0, 0.2, 12.0, 0),
        row(4, 20240115, 20, 200, 2, 0, 3, 20.0, 0.2, 72.0, 0),
    ]
    _write_csv(raw_dir / "sales.csv", sales_header, rows)


@pytest.fixture(scope="module")
def pipeline():
    """Seed CSVs, execute the three notebooks in order, yield Spark + namespaces."""
    tmp = Path(tempfile.mkdtemp(prefix="retail-pipeline-"))
    warehouse = tmp / "warehouse"
    derby = tmp / "derby"
    warehouse.mkdir()
    derby.mkdir()

    cwd_orig = os.getcwd()
    os.chdir(tmp)
    spark = _make_spark_session(warehouse, derby)
    try:
        _seed_raw_files(tmp / "Files" / "raw")
        ns_by_layer = {}
        for nb in ["01_bronze_ingest", "02_silver_dq", "03_gold_model"]:
            code = _read_notebook_source(REPO_ROOT / f"{nb}.Notebook" / "notebook-content.py")
            ns = {"spark": spark}
            exec(compile(code, f"<{nb}>", "exec"), ns)
            ns_by_layer[nb] = ns
        yield {"spark": spark, "ns": ns_by_layer, "tmp": tmp}
    finally:
        spark.stop()
        os.chdir(cwd_orig)


# --- Bronze --------------------------------------------------------------


def test_bronze_all_six_tables_created(pipeline):
    spark = pipeline["spark"]
    for name in ["stores", "products", "promotions", "customers", "dates", "sales"]:
        assert spark.catalog.tableExists(f"bronze_{name}")


def test_bronze_metadata_columns_on_every_table(pipeline):
    spark = pipeline["spark"]
    for name in ["stores", "products", "promotions", "customers", "dates", "sales"]:
        cols = set(spark.table(f"bronze_{name}").columns)
        assert "_ingested_at_utc" in cols
        assert "_ingestion_run_id" in cols


def test_bronze_sales_row_count_preserves_all_raw_rows(pipeline):
    spark = pipeline["spark"]
    assert spark.table("bronze_sales").count() == 6


# --- Silver DQ / quarantine ----------------------------------------------


def _quarantine_count(spark, rule):
    return spark.table("dq_quarantine").filter(f"rule = '{rule}'").count()


def test_silver_quarantine_null_pk(pipeline):
    spark = pipeline["spark"]
    assert _quarantine_count(spark, "null_pk") == 1


def test_silver_quarantine_duplicate_pk(pipeline):
    spark = pipeline["spark"]
    assert _quarantine_count(spark, "duplicate_pk") == 1


def test_silver_quarantine_orphan_fk(pipeline):
    spark = pipeline["spark"]
    assert _quarantine_count(spark, "fk_product_id_missing") == 1


def test_silver_sales_final_row_count(pipeline):
    spark = pipeline["spark"]
    assert spark.table("silver_sales").count() == 3


def test_silver_sales_ids(pipeline):
    spark = pipeline["spark"]
    ids = sorted(r.sales_id for r in spark.table("silver_sales").select("sales_id").collect())
    assert ids == [1, 2, 4]


# --- Gold ---------------------------------------------------------------


def test_gold_fact_flags(pipeline):
    spark = pipeline["spark"]
    rows = {
        r["sales_id"]: r
        for r in spark.table("gold_fact_sales")
        .select("sales_id", "is_return_flag", "has_promo", "net_amount_abs")
        .collect()
    }
    assert rows[1].is_return_flag is False
    assert rows[1].has_promo is True
    assert rows[1].net_amount_abs == 24.0
    assert rows[2].is_return_flag is True
    assert rows[2].has_promo is False
    assert rows[2].net_amount_abs == 60.0
    assert rows[4].has_promo is False


def test_gold_fact_grain_unique(pipeline):
    spark = pipeline["spark"]
    fact = spark.table("gold_fact_sales")
    assert fact.count() == fact.select("sales_id").distinct().count()


# --- ETL log ------------------------------------------------------------


def test_etl_run_log_records_final_silver_counts(pipeline):
    spark = pipeline["spark"]
    silver_sales_rows = spark.table("etl_run_log").filter("table_name = 'silver_sales' AND layer = 'silver'").collect()
    assert len(silver_sales_rows) == 1
    assert silver_sales_rows[0].row_count == 3
    assert silver_sales_rows[0].source_path == "bronze_sales"


# --- Bronze key contract ------------------------------------------------


def test_key_contract_fails_on_non_integer_key(pipeline):
    spark = pipeline["spark"]
    check_key_contract = pipeline["ns"]["01_bronze_ingest"]["check_key_contract"]
    df = spark.createDataFrame([("not-an-int",)], ["sales_id"])
    with pytest.raises(ValueError, match="must be an integer"):
        check_key_contract(df, "sales", ["sales_id"])
