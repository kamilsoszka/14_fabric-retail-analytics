
from __future__ import annotations

import ast
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

REQUIRED_NOTEBOOKS = {
    "01_bronze_ingest.Notebook",
    "02_silver_dq.Notebook",
    "03_gold_model.Notebook",
    "03_nb_report_builder.Notebook",
}

NOTEBOOK_PATHS = sorted(ROOT.glob("*.Notebook/notebook-content.py"))


@pytest.fixture(
    scope="module",
    params=NOTEBOOK_PATHS,
    ids=lambda p: p.parent.name,
)
def notebook_text(request) -> str:
    return request.param.read_text(encoding="utf-8-sig")


def test_required_notebooks_present():
    actual_names = {p.parent.name for p in NOTEBOOK_PATHS}

    missing = REQUIRED_NOTEBOOKS - actual_names

    assert not missing, (
        f"Missing required notebooks: {sorted(missing)}"
    )


def test_notebooks_present():
    assert NOTEBOOK_PATHS, "No Fabric notebooks found"


def test_fabric_prologue(notebook_text: str):
    assert notebook_text.lstrip().startswith("# Fabric notebook source")
    assert "# META {" in notebook_text[:2000]


def test_python_syntax(notebook_text: str):
    ast.parse(notebook_text)


def test_no_forbidden_patterns(notebook_text: str):
    lowered = notebook_text.lower()

    assert "getpass" not in lowered
    assert "input(" not in lowered
    assert "bearer " not in lowered
    assert "sk-" not in lowered
