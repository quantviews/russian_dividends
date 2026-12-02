import json
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest

from official_dividends import normalize_foreign, FOREIGN_PATH
from adjust_splits import process_file

REGISTRY = FOREIGN_PATH.with_name("foreign_dividends_AGRO.json")


def raw():
    return pl.DataFrame({"closing_date": ["2014-10-01", "2019-04-26", "2021-09-10"],
        "year": [2014, 2018, 2021], "period_type": ["full year"] * 3,
        "dividend_value": [0.46, 0.41, 0.89], "currency": ["USD"] * 3})


def test_gdr_basis_date_and_amount_corrections():
    result = normalize_foreign(raw(), "AGRO")
    assert result.height == 16
    assert result.filter(pl.col("closing_date") == "2014-10-01").is_empty()
    assert result.filter(pl.col("closing_date") == "2014-10-03").height == 1
    entries = json.loads(REGISTRY.read_text(encoding="utf-8"))["entries"]
    for r in entries:
        value = result.filter(pl.col("closing_date") == r["closing_date"])["dividend_value"][0]
        assert value == float(Decimal(r["original_amount"]) * Decimal(r["rate"]))
        assert r["gdrs_per_share"] == "5" and r["normalization_factor"] == "1"
    assert next(r for r in entries if r["closing_date"] == "2019-04-26")["original_amount"] == "0.39"
    assert normalize_foreign(result, "AGRO").equals(result)


def test_gdr_basis_and_alias_conflicts_fail_closed(tmp_path):
    registry = json.loads(REGISTRY.read_text(encoding="utf-8"))
    for row in registry["entries"]:
        row["rate_path"] = str((FOREIGN_PATH.parent.parent / row["rate_path"]).resolve())
    registry["entries"][0]["normalization_factor"] = "5"
    path = tmp_path / "bad.json"
    path.write_text(json.dumps(registry), encoding="utf-8")
    with pytest.raises(ValueError, match="GDR amount basis"):
        normalize_foreign(raw(), "AGRO", path)
    duplicate = raw().head(1).with_columns(pl.lit("2014-10-03").alias("closing_date"))
    with pytest.raises(ValueError, match="duplicate"):
        normalize_foreign(pl.concat([raw(), duplicate]), "AGRO")
    with pytest.raises(ValueError, match="unreviewed"):
        normalize_foreign(raw().with_columns(pl.lit("2026-01-01").alias("closing_date")), "AGRO")


def test_agro_raw_unchanged_and_csv_repeatable(tmp_path):
    source, target = tmp_path / "raw.csv", tmp_path / "AGRO.csv"
    raw().write_csv(source)
    original = source.read_bytes()
    process_file("AGRO", str(source), str(target), {})
    expected = target.read_bytes()
    process_file("AGRO", str(source), str(target), {})
    assert target.read_bytes() == expected
    assert source.read_bytes() == original
    assert pl.read_csv(target).width == 4


def test_agro_parser_accepts_reviewed_dollar_source(tmp_path):
    import pandas as pd
    from dividend_parser import _save_raw_csv
    rows = raw().to_dicts()
    for row in rows:
        row["closing_date"] = pd.Timestamp(row["closing_date"])
    _save_raw_csv(pd.DataFrame(rows), "AGRO.csv", str(tmp_path))
    saved = pl.read_csv(tmp_path / "AGRO.csv")
    assert saved["currency"].to_list() == ["USD"] * 3
    assert saved["dividend_value"].to_list() == [0.46, 0.41, 0.89]
