import csv
import importlib.util
import json
from pathlib import Path

spec = importlib.util.spec_from_file_location("coverage_tool", Path(__file__).parents[1] / "metadata" / "coverage.py")
tool = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tool)


def test_timezone_only_sla_is_not_filled(tmp_path):
    (tmp_path / "a.json").write_text(json.dumps({"sla": {"timezone": "UTC"}, "termsOfUse": {"content": "x"}}))
    total, counts = tool.coverage(tmp_path)
    assert total == 1 and counts == {"terms": 1, "policy": 0, "sla": 0}


def test_record_replaces_the_same_day(tmp_path):
    path = tmp_path / "c.csv"
    zero = dict.fromkeys(tool.ITEMS, 0)
    tool.record(path, "2026-01-01", 1, zero, 2, 1)
    tool.record(path, "2026-01-01", 3, zero, None, None)
    rows = list(csv.DictReader(path.open()))
    assert [(r["date"], r["contracts"], r["products"]) for r in rows] == [("2026-01-01", "3", "")]


def test_with_schema_counts_products_that_have_avsc(tmp_path):
    (tmp_path / "dataproduct-a" / "schema").mkdir(parents=True)
    (tmp_path / "dataproduct-a" / "schema" / "a.avsc").write_text("{}")
    assert tool.with_schema(tmp_path, ["a", "b"]) == 1
    (tmp_path / "dataproduct-inventory-event" / "schema").mkdir(parents=True)
    (tmp_path / "dataproduct-inventory-event" / "schema" / "s.avsc").write_text("{}")
    assert tool.with_schema(tmp_path, ["component-stock"]) == 1
