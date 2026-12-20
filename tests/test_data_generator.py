"""Schema and contract tests for scripts/generate_retail_data.py."""

import csv
import importlib.util
from datetime import datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
GENERATOR_PATH = REPO_ROOT / "scripts" / "generate_retail_data.py"

EXPECTED_COLUMNS = {
    "stores.csv": [
        "store_id",
        "store_name",
        "city",
        "store_type",
        "staff_count",
        "size_m2",
        "has_cafe",
        "opening_year",
        "region",
        "renovation_year",
        "parking_spots",
        "store_rating",
        "has_delivery_service",
        "floor_number",
        "distance_to_city_center_km",
        "annual_rent_cost",
        "store_size_multiplier",
    ],
    "products.csv": [
        "product_id",
        "product_name",
        "category",
        "brand",
        "unit_cost",
        "unit_price",
        "margin_pct",
        "weight_kg",
        "color",
        "material",
        "supplier_id",
        "is_active",
        "min_stock",
        "tax_rate",
        "has_warranty",
        "eco_friendly",
        "seasonality_factor",
        "warranty_months",
        "eco_score",
        "release_year",
        "sku_count",
        "is_discontinued",
        "product_rating",
        "stock_status",
    ],
    "promotions.csv": [
        "promo_id",
        "promo_name",
        "discount_pct",
        "discount_fixed",
        "promo_type",
        "is_active",
        "min_spend",
        "channel",
        "budget",
        "start_date",
        "end_date",
        "target_audience",
        "max_discount_cap",
        "is_stackable",
        "redemption_rate",
        "code_required",
        "promo_uplift_factor",
    ],
    "customers.csv": [
        "customer_id",
        "full_name",
        "email_address",
        "age",
        "gender",
        "city",
        "loyalty_tier",
        "loyalty_points",
        "is_active",
        "preferred_language",
        "total_spend",
        "registration_date",
        "annual_income",
        "income_bracket",
        "education_level",
        "marital_status",
        "children_count",
        "loyalty_segment",
        "satisfaction_score",
        "days_since_last_purchase",
        "has_subscription",
        "preferred_contact_method",
        "spend_multiplier",
    ],
    "dates.csv": [
        "date_key",
        "full_date",
        "year",
        "quarter_number",
        "quarter_name",
        "month_number",
        "month_name",
        "weekday_number",
        "weekday_name",
        "is_weekend",
        "year_month",
        "year_month_number",
        "year_quarter",
        "year_quarter_number",
        "year_week",
        "year_week_number",
        "is_holiday",
    ],
    "sales.csv": [
        "sales_id",
        "date_key",
        "product_id",
        "customer_id",
        "store_id",
        "promo_id",
        "qty",
        "unit_price",
        "tax_rate",
        "net_amount",
        "payment_method",
        "channel",
        "gross_value",
        "discount_amount",
        "tax_amount",
        "ship_cost",
        "is_return",
        "ship_weight",
        "discount_applied",
        "return_reason",
        "delivery_days",
        "hour",
    ],
}


def _load_generator():
    spec = importlib.util.spec_from_file_location("generate_retail_data", GENERATOR_PATH)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _read_csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        assert reader.fieldnames is not None
        return list(reader.fieldnames), list(reader)


def test_generator_matches_input_contract_and_referential_integrity(tmp_path: Path):
    gen = _load_generator()
    gen.generate_retail_dataset(
        output_dir=tmp_path,
        n_sales=500,
        n_customers=50,
        n_products=25,
        n_stores=10,
        n_promotions=10,
        seed=42,
        end_date=datetime(2025, 3, 31),
    )

    tables: dict[str, list[dict[str, str]]] = {}
    for filename, expected_cols in EXPECTED_COLUMNS.items():
        path = tmp_path / filename
        assert path.exists(), f"missing generated file: {filename}"
        cols, rows = _read_csv_rows(path)
        assert cols == expected_cols, f"column mismatch in {filename}"
        tables[filename] = rows

    assert len(tables["stores.csv"]) == 10
    assert len(tables["products.csv"]) == 25
    assert len(tables["promotions.csv"]) == 11
    assert "0" in {r["promo_id"] for r in tables["promotions.csv"]}
    assert len(tables["customers.csv"]) == 50
    assert len(tables["sales.csv"]) == 500

    pk_map = [
        ("stores.csv", "store_id"),
        ("products.csv", "product_id"),
        ("promotions.csv", "promo_id"),
        ("customers.csv", "customer_id"),
        ("dates.csv", "date_key"),
        ("sales.csv", "sales_id"),
    ]
    for filename, pk in pk_map:
        keys = [r[pk] for r in tables[filename]]
        assert all(keys)
        assert len(keys) == len(set(keys))

    store_ids = {r["store_id"] for r in tables["stores.csv"]}
    product_ids = {r["product_id"] for r in tables["products.csv"]}
    customer_ids = {r["customer_id"] for r in tables["customers.csv"]}
    promo_ids = {r["promo_id"] for r in tables["promotions.csv"]}
    date_keys = {r["date_key"] for r in tables["dates.csv"]}

    for row in tables["sales.csv"]:
        assert row["store_id"] in store_ids
        assert row["product_id"] in product_ids
        assert row["customer_id"] in customer_ids
        assert row["promo_id"] in promo_ids
        assert row["date_key"] in date_keys


def test_generator_is_deterministic_for_same_seed(tmp_path: Path):
    gen = _load_generator()
    end_date = datetime(2024, 6, 30)

    out_a = tmp_path / "run_a"
    out_b = tmp_path / "run_b"

    for out_dir in (out_a, out_b):
        gen.generate_retail_dataset(
            output_dir=out_dir,
            n_sales=100,
            n_customers=20,
            n_products=15,
            n_stores=5,
            n_promotions=5,
            seed=123,
            end_date=end_date,
        )

    for filename in EXPECTED_COLUMNS:
        text_a = (out_a / filename).read_text(encoding="utf-8")
        text_b = (out_b / filename).read_text(encoding="utf-8")
        assert text_a == text_b
