"""Contract tests between the Direct Lake semantic model (TMDL) and the PBIR report.

These tests validate the *shipped artifacts*: they parse TMDL files and report JSON
as text, not the running Fabric model. Report tests are skipped when the report
folder is absent from the repository.
"""

import json
import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
MODEL_DIR = REPO_ROOT / "Retail Analytics.SemanticModel" / "definition"
TABLES_DIR = MODEL_DIR / "tables"
REPORT_DIR = REPO_ROOT / "Retail Analytics Dashboard.Report"

EXPECTED_TABLES = {
    "_Measures",
    "gold_dim_customer",
    "gold_dim_date",
    "gold_dim_product",
    "gold_dim_promotion",
    "gold_dim_store",
    "gold_fact_sales",
}

FACT_FK_COLUMNS = {"date_key", "product_id", "customer_id", "store_id", "promo_id"}
FACT_RAW_NUMERIC_COLUMNS = {
    "qty",
    "unit_price",
    "tax_rate",
    "net_amount",
    "gross_value",
    "discount_amount",
    "tax_amount",
    "ship_cost",
    "is_return",
    "ship_weight",
    "discount_applied",
    "delivery_days",
    "hour",
    "net_amount_abs",
}
FACT_REQUIRED_COLUMNS = (
    FACT_FK_COLUMNS
    | {
        "sales_id",
        "qty",
        "net_amount",
        "gross_value",
        "discount_amount",
        "tax_amount",
        "ship_cost",
        "is_return",
    }
)


def _tmdl_files() -> list[Path]:
    if not TABLES_DIR.exists():
        pytest.skip(f"TMDL tables directory missing: {TABLES_DIR}")
    return sorted(TABLES_DIR.glob("*.tmdl"))


def _read_table(name: str) -> str:
    path = TABLES_DIR / f"{name}.tmdl"
    if not path.exists():
        pytest.skip(f"TMDL table missing: {path}")
    return path.read_text(encoding="utf-8")


def _model_text() -> str:
    path = MODEL_DIR / "model.tmdl"
    if not path.exists():
        pytest.skip(f"model.tmdl missing: {path}")
    return path.read_text(encoding="utf-8")


def _fact_column_block(fact_text: str, col: str) -> str:
    pattern = rf"column {re.escape(col)}\b.*?(?=\n\s+(?:column|partition)\b|\Z)"
    match = re.search(pattern, fact_text, re.DOTALL)
    assert match, f"gold_fact_sales column {col} block not found"
    return match.group(0)


# --- Tables & files ------------------------------------------------------


def test_expected_tmdl_tables_present():
    names = {p.stem for p in _tmdl_files()}
    assert names == EXPECTED_TABLES, (
        f"missing: {EXPECTED_TABLES - names}, extra: {names - EXPECTED_TABLES}"
    )


def test_model_references_every_table():
    text = _model_text()
    for table in EXPECTED_TABLES:
        assert f"ref table {table}" in text, f"{table} not referenced in model.tmdl"


# --- Model-level properties & annotations --------------------------------


def test_auto_date_time_disabled():
    assert "annotation __PBI_TimeIntelligenceEnabled = 0" in _model_text()


def test_direct_lake_source_declared():
    text = _model_text()
    assert "DirectLake" in text or "Direct Lake" in text or "lh_retail_analytics" in text


def test_discourage_implicit_measures_enabled():
    """Verify discourageImplicitMeasures is set as a model property, not an annotation."""
    text = _model_text()
    assert re.search(r"^\s+discourageImplicitMeasures\s*$", text, re.MULTILINE), (
        "model.tmdl must set the `discourageImplicitMeasures` model property"
    )
    assert not re.search(r"^\s+annotation\s+discourageImplicitMeasures\b", text, re.MULTILINE), (
        "remove redundant `annotation discourageImplicitMeasures` from model.tmdl"
    )


# --- Fact table columns -------------------------------------------------


def test_fact_has_required_columns():
    text = _read_table("gold_fact_sales")
    for col in FACT_REQUIRED_COLUMNS:
        assert re.search(rf"^\s+column {re.escape(col)}\b", text, re.MULTILINE), (
            f"gold_fact_sales missing column {col}"
        )


def test_fact_fk_columns_are_hidden_and_not_summarized():
    text = _read_table("gold_fact_sales")
    for col in sorted(FACT_FK_COLUMNS | {"sales_id"}):
        body = _fact_column_block(text, col)
        assert re.search(r"^\s+isHidden\s*$", body, re.MULTILINE), f"{col} must be hidden"
        assert "summarizeBy: none" in body, f"{col} must have summarizeBy: none"


def test_fact_raw_numeric_columns_are_hidden_and_not_summarized():
    text = _read_table("gold_fact_sales")
    for col in sorted(FACT_RAW_NUMERIC_COLUMNS):
        body = _fact_column_block(text, col)
        assert re.search(r"^\s+isHidden\s*$", body, re.MULTILINE), (
            f"raw numeric fact column {col} must be hidden"
        )
        assert "summarizeBy: none" in body, (
            f"raw numeric fact column {col} must have summarizeBy: none"
        )


# --- Measures -----------------------------------------------------------


def test_measures_table_has_expected_measures():
    text = _read_table("_Measures")
    expected = [
        "Total Sales",
        "Total Quantity",
        "Gross Revenue",
        "Total Discount",
        "Total Tax",
        "Total Shipping Cost",
        "Total Orders",
    ]
    for name in expected:
        assert re.search(rf"measure '{re.escape(name)}'", text), f"measure '{name}' missing"


def test_measures_reference_existing_columns():
    """Every SUM(table[col]) / DISTINCTCOUNT(...) referenced by a measure must exist in TMDL."""
    measures = _read_table("_Measures")
    refs = re.findall(r"(\w+)\[([^\]]+)\]", measures)
    all_columns = {}
    for path in _tmdl_files():
        table = path.stem
        cols = set(
            re.findall(r"^\s+column (\S+)", path.read_text(encoding="utf-8"), re.MULTILINE)
        )
        all_columns[table] = cols
    for table, col in refs:
        assert table in all_columns, f"measure references unknown table: {table}"
        assert col in all_columns[table], f"measure references unknown column: {table}[{col}]"


def test_measure_format_strings_are_present():
    text = _read_table("_Measures")
    measure_blocks = re.findall(r"measure '[^']+'.*?(?=\n\s+measure |\Z)", text, re.DOTALL)
    assert measure_blocks, "no measures found"
    for block in measure_blocks:
        assert "formatString:" in block, f"measure without formatString:\n{block[:200]}"


# --- Relationships ------------------------------------------------------


def test_relationships_file_or_model_mentions_fk_pairs():
    """Relationships can live in relationships.tmdl or inside model.tmdl."""
    candidates = list(MODEL_DIR.glob("*.tmdl"))
    combined = ""
    for path in candidates:
        combined += path.read_text(encoding="utf-8")
    if "relationship" not in combined.lower():
        pytest.skip("no relationship declarations found in TMDL files")
    for col in FACT_FK_COLUMNS:
        assert col in combined, f"no relationship references fact column {col}"


# --- PBIR report (skipped when absent) ---------------------------------


def _report_visual_files() -> list[Path]:
    if not REPORT_DIR.exists():
        pytest.skip("Retail Analytics Dashboard.Report not present in repository")
    return sorted(REPORT_DIR.rglob("visual.json"))


def test_report_visuals_reference_model_fields():
    """Every visual query must reference a table[column] or measure that exists in the model."""
    visuals = _report_visual_files()
    if not visuals:
        pytest.skip("no visual.json files in report")

    all_columns: dict[str, set[str]] = {}
    for path in _tmdl_files():
        all_columns[path.stem] = set(
            re.findall(r"^\s+column (\S+)", path.read_text(encoding="utf-8"), re.MULTILINE)
        )
    measure_names = set(re.findall(r"measure '([^']+)'", _read_table("_Measures")))

    missing: list[str] = []
    for vp in visuals:
        data = json.loads(vp.read_text(encoding="utf-8"))
        payload = json.dumps(data)
        for table, field in re.findall(r'"([A-Za-z_][\w]*)\.([A-Za-z_][\w]*)"', payload):
            if table in all_columns and field not in all_columns[table] and field not in measure_names:
                missing.append(f"{vp.name}: {table}.{field}")
    assert not missing, "visuals reference fields missing from model:\n" + "\n".join(missing[:20])


def test_report_has_expected_pages():
    if not REPORT_DIR.exists():
        pytest.skip("Retail Analytics Dashboard.Report not present in repository")
    pages_dir = REPORT_DIR / "definition" / "pages"
    if not pages_dir.exists():
        pytest.skip("no pages directory in report")
    pages = list(pages_dir.glob("*/page.json"))
    assert len(pages) == 3, f"expected 3 report pages, found {len(pages)}"
