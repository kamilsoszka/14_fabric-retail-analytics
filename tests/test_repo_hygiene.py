from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_required_root_files():
    for name in ("README.md", "LICENSE", "pyproject.toml", ".gitignore", "SECURITY.md"):
        assert (ROOT / name).exists(), f"Missing {name} in repo root"


def test_no_forbidden_artifacts():
    for pat in ("*.pbix", "cache.abf", "localSettings.json"):
        assert not list(ROOT.rglob(pat)), f"Forbidden artifact matching {pat}"


def test_package_version():
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "retail_analytics", ROOT / "src" / "retail_analytics" / "__init__.py"
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.__version__ == "0.1.0"
